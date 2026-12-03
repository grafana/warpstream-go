// Command agent is a fake WarpStream agent: a stateless Kafka-protocol server
// that accepts produce requests for any partition from any client, persists
// the records in the driver's store before acknowledging them, and reports
// every agent in Metadata. How it answers (latency, errors, omitted partitions,
// dropped connections, Metadata membership and leaders) follows the control
// file the driver writes.
package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/antithesishq/antithesis-sdk-go/random"
	"github.com/klauspost/compress/s2"
	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/grafana/warpstream-go/antithesis/wgo/internal/proto"
)

var crc32c = crc32.MakeTable(crc32.Castagnoli)

type agent struct {
	nodeID      int32
	allAgents   []int32
	hosts       map[int32]string
	port        int32
	controlPath string
	storeURL    string
	http        *http.Client
	offsets     sync.Map // proto.TP -> *atomic.Int64
	lastSeq     atomic.Int64
}

func main() {
	log.SetFlags(log.Lmicroseconds | log.LUTC)
	nodeID, err := strconv.Atoi(os.Getenv("NODE_ID"))
	if err != nil {
		log.Fatalf("NODE_ID: %v", err)
	}
	a := &agent{
		nodeID:      int32(nodeID),
		hosts:       map[int32]string{},
		port:        9092,
		controlPath: envOr("CONTROL_PATH", "/control/control.json"),
		storeURL:    envOr("STORE_URL", "http://driver:8080/store"),
		http:        &http.Client{Timeout: 5 * time.Second},
	}
	a.lastSeq.Store(-1)
	for i, h := range strings.Split(envOr("AGENTS", "agent1,agent2,agent3,agent4"), ",") {
		id := proto.AgentNodeID(i)
		a.allAgents = append(a.allAgents, id)
		a.hosts[id] = h
	}

	ln, err := net.Listen("tcp", ":9092")
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("agent %d listening on :9092", a.nodeID)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sig
		log.Printf("agent %d shutting down", a.nodeID)
		os.Exit(0)
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		go a.serve(conn)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func (a *agent) control() proto.Control {
	c, ok := proto.ReadControl(a.controlPath)
	if !ok {
		c = proto.DefaultControl(a.allAgents)
	}
	if prev := a.lastSeq.Swap(c.Seq); prev != c.Seq {
		log.Printf("control seq %d: advertised=%v behaviour=%s", c.Seq, c.Advertised, c.Agents[a.nodeID].Name)
	}
	return c
}

func (a *agent) behaviour(c proto.Control) proto.Behaviour {
	b, ok := c.Agents[a.nodeID]
	if !ok {
		return proto.Healthy()
	}
	return b
}

// chance reports true with probability pct/100, from Antithesis randomness.
func chance(pct int) bool {
	if pct <= 0 {
		return false
	}
	if pct >= 100 {
		return true
	}
	return random.GetRandom()%100 < uint64(pct)
}

func between(lo, hi int) int {
	if hi <= lo {
		return lo
	}
	return lo + int(random.GetRandom()%uint64(hi-lo+1))
}

// serve handles one connection. Like a Kafka broker, it answers requests on a
// connection one at a time, in order.
func (a *agent) serve(conn net.Conn) {
	defer conn.Close()
	size := make([]byte, 4)
	for {
		if _, err := io.ReadFull(conn, size); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(size))
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		reader := kbin.Reader{Src: body}
		key := reader.Int16()
		version := reader.Int16()
		corr := reader.Int32()
		reader.NullableString()
		kreq := kmsg.RequestForKey(key)
		if kreq == nil {
			log.Printf("unknown request key %d", key)
			return
		}
		kreq.SetVersion(version)
		if kreq.IsFlexible() {
			kmsg.SkipTags(&reader)
		}
		if err := kreq.ReadFrom(reader.Src); err != nil {
			log.Printf("parse %s v%d: %v", kmsg.NameForKey(key), version, err)
			return
		}

		var kresp kmsg.Response
		switch req := kreq.(type) {
		case *kmsg.ApiVersionsRequest:
			kresp = a.apiVersions(req)
		case *kmsg.MetadataRequest:
			kresp = a.metadata(req)
		case *kmsg.ProduceRequest:
			var closeConn bool
			kresp, closeConn = a.produce(req)
			if closeConn {
				return
			}
		default:
			log.Printf("unsupported request %s", kmsg.NameForKey(key))
			return
		}
		if kresp == nil {
			continue
		}

		buf := make([]byte, 8, 256)
		if kresp.IsFlexible() && kresp.Key() != kmsg.ApiVersions.Int16() {
			buf = append(buf, 0)
		}
		buf = kresp.AppendTo(buf)
		binary.BigEndian.PutUint32(buf[:4], uint32(len(buf)-4))
		binary.BigEndian.PutUint32(buf[4:8], uint32(corr))
		if _, err := conn.Write(buf); err != nil {
			return
		}
	}
}

var supported = []kmsg.ApiVersionsResponseApiKey{
	{ApiKey: kmsg.Produce.Int16(), MinVersion: 3, MaxVersion: 11},
	{ApiKey: kmsg.Metadata.Int16(), MinVersion: 0, MaxVersion: 12},
	{ApiKey: kmsg.ApiVersions.Int16(), MinVersion: 0, MaxVersion: 4},
}

func (a *agent) apiVersions(req *kmsg.ApiVersionsRequest) kmsg.Response {
	resp := req.ResponseKind().(*kmsg.ApiVersionsResponse)
	if req.Version > 4 {
		resp.Version = 0
		resp.ErrorCode = kerr.UnsupportedVersion.Code
	}
	resp.ApiKeys = supported
	return resp
}

func (a *agent) metadata(req *kmsg.MetadataRequest) kmsg.Response {
	c := a.control()
	resp := req.ResponseKind().(*kmsg.MetadataResponse)
	for _, id := range c.Advertised {
		resp.Brokers = append(resp.Brokers, kmsg.MetadataResponseBroker{NodeID: id, Host: a.hosts[id], Port: a.port})
	}
	cluster := "wgo-antithesis"
	resp.ClusterID = &cluster
	if len(c.Advertised) > 0 {
		resp.ControllerID = c.Advertised[0]
	}

	noLeader := map[proto.TP]bool{}
	for _, tp := range c.NoLeader {
		noLeader[tp] = true
	}
	stale := map[proto.TP]bool{}
	for _, tp := range c.StaleLeader {
		stale[tp] = true
	}
	hidden := map[proto.TP]bool{}
	for _, tp := range c.Hidden {
		hidden[tp] = true
	}
	hiddenTopic := map[string]bool{}
	for _, t := range c.HiddenTopics {
		hiddenTopic[t] = true
	}
	describe := func(t proto.TopicSpec) kmsg.MetadataResponseTopic {
		name := t.Name
		out := kmsg.MetadataResponseTopic{Topic: &name, TopicID: proto.TopicID(t.Name), ErrorCode: t.ErrorCode}
		if t.ErrorCode != 0 {
			return out
		}
		for p := int32(0); p < t.Partitions; p++ {
			tp := proto.TP{Topic: t.Name, Partition: p}
			if hidden[tp] {
				continue
			}
			leader := proto.LeaderFor(t.Name, p, c.Advertised)
			switch {
			case noLeader[tp]:
				leader = -1
			case stale[tp]:
				leader = 99
			}
			out.Partitions = append(out.Partitions, kmsg.MetadataResponseTopicPartition{
				Partition: p, Leader: leader, Replicas: []int32{leader}, ISR: []int32{leader},
			})
		}
		return out
	}

	if req.Topics == nil {
		for _, t := range c.Topics {
			if !hiddenTopic[t.Name] {
				resp.Topics = append(resp.Topics, describe(t))
			}
		}
		return resp
	}
	for _, rt := range req.Topics {
		if rt.Topic == nil {
			continue
		}
		if t, ok := c.Topic(*rt.Topic); ok && !hiddenTopic[t.Name] {
			resp.Topics = append(resp.Topics, describe(t))
			continue
		}
		name := *rt.Topic
		resp.Topics = append(resp.Topics, kmsg.MetadataResponseTopic{Topic: &name, ErrorCode: kerr.UnknownTopicOrPartition.Code})
	}
	return resp
}

type partitionOutcome struct {
	topic     string
	partition int32
	code      int16
	store     bool
	omit      bool
	records   []proto.StoredRecord
}

func (a *agent) produce(req *kmsg.ProduceRequest) (kmsg.Response, bool) {
	c := a.control()
	b := a.behaviour(c)
	resp := req.ResponseKind().(*kmsg.ProduceResponse)
	// A partition the client won't see succeed (an error, an omission, or a
	// dropped connection) is stored only when the behaviour says so, so a
	// client that treats one as acknowledged is caught.
	closeConn := chance(b.ClosePct)

	var outcomes []*partitionOutcome
	for _, rt := range req.Topics {
		spec, known := c.Topic(rt.Topic)
		for _, rp := range rt.Partitions {
			o := &partitionOutcome{topic: rt.Topic, partition: rp.Partition}
			outcomes = append(outcomes, o)
			if !known || spec.ErrorCode != 0 || rp.Partition < 0 || rp.Partition >= spec.Partitions {
				o.code = kerr.UnknownTopicOrPartition.Code
				continue
			}
			recs, problem := decodeBatches(rt.Topic, rp.Partition, rp.Records)
			assert.Always(problem == "", "agents receive well-formed record batches", map[string]any{
				"agent": a.nodeID, "topic": rt.Topic, "partition": rp.Partition, "problem": problem,
			})
			if problem != "" {
				log.Printf("malformed batch for %s/%d: %s", rt.Topic, rp.Partition, problem)
				o.code = kerr.CorruptMessage.Code
				continue
			}
			o.records = recs
			o.store = true
			if chance(b.ErrorPct) {
				codes := b.ErrorCodes
				if len(codes) == 0 {
					codes = []int16{kerr.NotLeaderForPartition.Code}
				}
				o.code = codes[random.GetRandom()%uint64(len(codes))]
				o.store = b.StoreOnError
			}
			o.omit = chance(b.OmitPct)
			if o.omit || closeConn {
				o.store = o.store && b.StoreOnError
			}
		}
	}

	// Latency lands either before or after the store, so a client timeout can
	// come before or after its records are durable.
	latency := time.Duration(between(b.LatencyMinMs, b.LatencyMaxMs)) * time.Millisecond
	sleepFirst := random.GetRandom()%2 == 0
	if sleepFirst {
		time.Sleep(latency)
	}

	var toStore []proto.StoredRecord
	for _, o := range outcomes {
		if o.store {
			toStore = append(toStore, o.records...)
		}
	}
	if len(toStore) > 0 {
		if err := a.store(toStore); err != nil {
			log.Printf("store: %v", err)
			for _, o := range outcomes {
				if o.store && o.code == 0 {
					o.code = kerr.KafkaStorageError.Code
				}
			}
		}
	}

	if !sleepFirst {
		time.Sleep(latency)
	}
	if closeConn {
		return nil, true
	}

	if b.ThrottleMaxMs > 0 {
		resp.ThrottleMillis = int32(between(0, b.ThrottleMaxMs))
	}
	byTopic := map[string]int{}
	for _, o := range outcomes {
		if o.omit {
			continue
		}
		idx, ok := byTopic[o.topic]
		if !ok {
			idx = len(resp.Topics)
			byTopic[o.topic] = idx
			resp.Topics = append(resp.Topics, kmsg.ProduceResponseTopic{Topic: o.topic})
		}
		p := kmsg.NewProduceResponseTopicPartition()
		p.Partition = o.partition
		p.ErrorCode = o.code
		if o.code == 0 {
			p.BaseOffset = a.advance(o.topic, o.partition, int64(len(o.records)))
		}
		resp.Topics[idx].Partitions = append(resp.Topics[idx].Partitions, p)
	}
	return resp, false
}

func (a *agent) advance(topic string, partition int32, n int64) int64 {
	v, _ := a.offsets.LoadOrStore(proto.TP{Topic: topic, Partition: partition}, new(atomic.Int64))
	return v.(*atomic.Int64).Add(n) - n
}

func (a *agent) store(records []proto.StoredRecord) error {
	body, err := json.Marshal(proto.StoreRequest{Agent: a.nodeID, Records: records})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.storeURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("store answered %s", resp.Status)
	}
	return nil
}

// decodeBatches parses every RecordBatch in raw and checks the invariants a
// broker relies on. problem is non-empty when the bytes are not a valid batch.
func decodeBatches(topic string, partition int32, raw []byte) (out []proto.StoredRecord, problem string) {
	if len(raw) == 0 {
		return nil, "empty records"
	}
	for len(raw) > 0 {
		if len(raw) < 12 {
			return nil, "truncated batch header"
		}
		length := int(int32(binary.BigEndian.Uint32(raw[8:12])))
		if length < 49 || 12+length > len(raw) {
			return nil, fmt.Sprintf("batch length %d does not fit %d bytes", length, len(raw))
		}
		one := raw[:12+length]
		raw = raw[12+length:]

		var rb kmsg.RecordBatch
		if err := rb.ReadFrom(one); err != nil {
			return nil, fmt.Sprintf("read batch: %v", err)
		}
		if rb.Magic != 2 {
			return nil, fmt.Sprintf("magic %d", rb.Magic)
		}
		if want := crc32.Checksum(one[21:], crc32c); uint32(rb.CRC) != want {
			return nil, fmt.Sprintf("crc %08x, want %08x", uint32(rb.CRC), want)
		}
		if rb.ProducerID != -1 || rb.ProducerEpoch != -1 || rb.FirstSequence != -1 {
			return nil, fmt.Sprintf("idempotent fields set: pid=%d epoch=%d seq=%d", rb.ProducerID, rb.ProducerEpoch, rb.FirstSequence)
		}
		if rb.Attributes&^0x7 != 0 {
			return nil, fmt.Sprintf("unexpected attributes %#x", rb.Attributes)
		}
		payload := rb.Records
		switch rb.Attributes & 0x7 {
		case 0:
		case 2:
			dec, err := s2.Decode(nil, payload)
			if err != nil {
				return nil, fmt.Sprintf("snappy: %v", err)
			}
			payload = dec
		default:
			return nil, fmt.Sprintf("codec %d", rb.Attributes&0x7)
		}

		var n int32
		maxTS := int64(0)
		for len(payload) > 0 {
			var rec kmsg.Record
			if err := rec.ReadFrom(payload); err != nil {
				return nil, fmt.Sprintf("read record %d: %v", n, err)
			}
			consumed := kbin.VarintLen(rec.Length) + int(rec.Length)
			if consumed > len(payload) {
				return nil, fmt.Sprintf("record %d length %d overruns payload", n, rec.Length)
			}
			payload = payload[consumed:]
			if rec.OffsetDelta != n {
				return nil, fmt.Sprintf("record %d has offset delta %d", n, rec.OffsetDelta)
			}
			ts := rb.FirstTimestamp + rec.TimestampDelta64
			if n == 0 || ts > maxTS {
				maxTS = ts
			}
			sr := proto.StoredRecord{Topic: topic, Partition: partition, Key: rec.Key, Value: rec.Value, TimestampMs: ts}
			for _, h := range rec.Headers {
				sr.Headers = append(sr.Headers, proto.Header{Key: h.Key, Value: h.Value})
			}
			out = append(out, sr)
			n++
		}
		if n != rb.NumRecords {
			return nil, fmt.Sprintf("NumRecords %d, decoded %d", rb.NumRecords, n)
		}
		if n == 0 {
			return nil, "batch with no records"
		}
		if rb.LastOffsetDelta != n-1 {
			return nil, fmt.Sprintf("LastOffsetDelta %d with %d records", rb.LastOffsetDelta, n)
		}
		if rb.MaxTimestamp != maxTS {
			return nil, fmt.Sprintf("MaxTimestamp %d, records max %d", rb.MaxTimestamp, maxTS)
		}
	}
	return out, ""
}
