// Package proto holds what the driver and the fake agents share: the
// self-describing record metadata, the control file the driver writes to steer
// agent behaviour, and the wire types agents use to hand stored records to the
// driver's store.
package proto

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/cespare/xxhash/v2"
)

// MetaHeader carries a record's ID and a checksum of everything the workload
// set on it, so any stored copy can be verified without the driver's model.
const MetaHeader = "wgo-meta"

// HookHeader is injected by the driver's produce-buffered hook, like a tracing
// hook injecting a trace-context header.
const HookHeader = "wgo-hook"

// Header is one record header as stored.
type Header struct {
	Key   string `json:"k"`
	Value []byte `json:"v"`
}

// Spec is what the workload sets on a record before producing it.
type Spec struct {
	ID        uint64
	Topic     string
	Partition int32
	Key       []byte
	Value     []byte
	Headers   []Header
	// TimestampMs is the explicit record timestamp, or 0 to let the client stamp it.
	TimestampMs int64
	// Hooked is whether the producing client runs the buffered hook.
	Hooked bool
}

// Meta returns the MetaHeader value for s.
func (s Spec) Meta() string {
	hooked := 0
	if s.Hooked {
		hooked = 1
	}
	return fmt.Sprintf("%d|%s|%d|%d|%d|%016x", s.ID, s.Topic, s.Partition, hooked, s.TimestampMs,
		checksum(s.Topic, s.Partition, s.Key, s.Value, s.Headers, s.TimestampMs))
}

func checksum(topic string, partition int32, key, value []byte, headers []Header, ts int64) uint64 {
	var d xxhash.Digest
	d.Reset()
	var b [8]byte
	writeBytes := func(p []byte) {
		if p == nil {
			_, _ = d.Write([]byte{0})
			return
		}
		_, _ = d.Write([]byte{1})
		binary.LittleEndian.PutUint64(b[:], uint64(len(p)))
		_, _ = d.Write(b[:])
		_, _ = d.Write(p)
	}
	writeBytes([]byte(topic))
	binary.LittleEndian.PutUint64(b[:], uint64(int64(partition)))
	_, _ = d.Write(b[:])
	writeBytes(key)
	writeBytes(value)
	binary.LittleEndian.PutUint64(b[:], uint64(len(headers)))
	_, _ = d.Write(b[:])
	for _, h := range headers {
		writeBytes([]byte(h.Key))
		// Kafka cannot tell a nil header value from an empty one.
		writeBytes(append([]byte{}, h.Value...))
	}
	binary.LittleEndian.PutUint64(b[:], uint64(ts))
	_, _ = d.Write(b[:])
	return d.Sum64()
}

// StoredRecord is one record as an agent decoded it from a produce request.
type StoredRecord struct {
	Topic       string   `json:"t"`
	Partition   int32    `json:"p"`
	Key         []byte   `json:"k"`
	Value       []byte   `json:"v"`
	Headers     []Header `json:"h"`
	TimestampMs int64    `json:"ts"`
}

// StoreRequest is the body an agent POSTs to the store before acknowledging.
type StoreRequest struct {
	Agent   int32          `json:"agent"`
	Records []StoredRecord `json:"records"`
}

// Verified is what Verify recovered from a stored record.
type Verified struct {
	ID          uint64
	Topic       string
	Partition   int32
	TimestampMs int64
	Hooked      bool
}

// Verify checks a stored record against its own metadata. It returns the
// recovered metadata and every way the stored copy differs from what was
// produced. ok is false when the metadata itself is missing or unreadable.
func Verify(r StoredRecord) (v Verified, problems []string, ok bool) {
	var (
		meta      []byte
		metaCount int
		hooks     []string
		user      []Header
	)
	for _, h := range r.Headers {
		switch h.Key {
		case MetaHeader:
			meta = h.Value
			metaCount++
		case HookHeader:
			hooks = append(hooks, string(h.Value))
		default:
			user = append(user, h)
		}
	}
	if metaCount != 1 {
		return v, []string{fmt.Sprintf("record has %d %s headers", metaCount, MetaHeader)}, false
	}
	parts := strings.Split(string(meta), "|")
	if len(parts) != 6 {
		return v, []string{fmt.Sprintf("malformed %s header %q", MetaHeader, meta)}, false
	}
	id, err1 := strconv.ParseUint(parts[0], 10, 64)
	partition, err2 := strconv.ParseInt(parts[2], 10, 32)
	ts, err3 := strconv.ParseInt(parts[4], 10, 64)
	sum, err4 := strconv.ParseUint(parts[5], 16, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil {
		return v, []string{fmt.Sprintf("unparsable %s header %q", MetaHeader, meta)}, false
	}
	v = Verified{ID: id, Topic: parts[1], Partition: int32(partition), TimestampMs: ts, Hooked: parts[3] == "1"}

	if r.Topic != v.Topic {
		problems = append(problems, fmt.Sprintf("stored in topic %q, produced to %q", r.Topic, v.Topic))
	}
	if r.Partition != v.Partition {
		problems = append(problems, fmt.Sprintf("stored in partition %d, produced to %d", r.Partition, v.Partition))
	}
	if v.TimestampMs != 0 && r.TimestampMs != v.TimestampMs {
		problems = append(problems, fmt.Sprintf("stored timestamp %d, produced with %d", r.TimestampMs, v.TimestampMs))
	}
	if got := checksum(v.Topic, v.Partition, r.Key, r.Value, user, v.TimestampMs); got != sum {
		problems = append(problems, "key, value or headers differ from what was produced")
	}
	if v.Hooked {
		found := false
		for _, h := range hooks {
			if h == parts[0] {
				found = true
			}
		}
		if !found {
			problems = append(problems, "the header the buffered hook injected is missing")
		}
	} else if len(hooks) > 0 {
		problems = append(problems, "hook header present on a record produced without hooks")
	}
	return v, problems, true
}

// TopicSpec is one topic the agents serve.
type TopicSpec struct {
	Name       string `json:"name"`
	Partitions int32  `json:"partitions"`
	// ErrorCode is a topic-level Metadata error, such as LEADER_NOT_AVAILABLE.
	ErrorCode int16 `json:"error_code,omitempty"`
}

// TP names one partition.
type TP struct {
	Topic     string `json:"t"`
	Partition int32  `json:"p"`
}

// Behaviour is how one agent answers produce requests.
type Behaviour struct {
	Name         string `json:"name"`
	LatencyMinMs int    `json:"latency_min_ms"`
	LatencyMaxMs int    `json:"latency_max_ms"`
	// ErrorPct is the chance, per partition, of answering with an error.
	ErrorPct int `json:"error_pct"`
	// ErrorCodes are the codes an error is drawn from.
	ErrorCodes []int16 `json:"error_codes,omitempty"`
	// StoreOnError stores a partition's records even when answering it with an
	// error, as a real agent can after a commit whose response is lost.
	StoreOnError bool `json:"store_on_error"`
	// OmitPct is the chance, per partition, of leaving it out of the response.
	OmitPct int `json:"omit_pct"`
	// ClosePct is the chance, per request, of closing the connection instead
	// of responding, after storing.
	ClosePct int `json:"close_pct"`
	// ThrottleMaxMs bounds the ThrottleMillis drawn for each response.
	ThrottleMaxMs int `json:"throttle_max_ms,omitempty"`
}

// Control is the whole steering state the driver writes for the agents.
type Control struct {
	Seq    int64       `json:"seq"`
	Topics []TopicSpec `json:"topics"`
	// Advertised is the NodeIDs listed as brokers in Metadata.
	Advertised []int32 `json:"advertised"`
	// NoLeader partitions are reported with Leader -1.
	NoLeader []TP `json:"no_leader,omitempty"`
	// StaleLeader partitions are reported with a leader missing from the broker list.
	StaleLeader []TP `json:"stale_leader,omitempty"`
	// Hidden partitions are left out of Metadata, as in a sparse response.
	Hidden []TP `json:"hidden,omitempty"`
	// HiddenTopics are left out of Metadata entirely.
	HiddenTopics []string            `json:"hidden_topics,omitempty"`
	Agents       map[int32]Behaviour `json:"agents"`
}

// Healthy is the behaviour of an agent with nothing wrong.
func Healthy() Behaviour {
	return Behaviour{Name: "healthy", LatencyMinMs: 1, LatencyMaxMs: 20}
}

// Topic names. MissingTopic is never created.
const (
	MainTopic    = "t1"
	GrowTopic    = "t2"
	MissingTopic = "t-missing"

	MainPartitions        = int32(8)
	GrowInitialPartitions = int32(2)
	GrowMaxPartitions     = int32(12)
)

// DefaultControl is the control state before the driver changes anything.
func DefaultControl(agents []int32) Control {
	c := Control{
		Topics: []TopicSpec{
			{Name: MainTopic, Partitions: MainPartitions},
			{Name: GrowTopic, Partitions: GrowInitialPartitions},
		},
		Advertised: append([]int32(nil), agents...),
		Agents:     map[int32]Behaviour{},
	}
	for _, a := range agents {
		c.Agents[a] = Healthy()
	}
	return c
}

// Topic returns the spec of name.
func (c Control) Topic(name string) (TopicSpec, bool) {
	for _, t := range c.Topics {
		if t.Name == name {
			return t, true
		}
	}
	return TopicSpec{}, false
}

// ReadControl reads the control file, or returns ok=false if it is absent or
// unreadable.
func ReadControl(path string) (Control, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Control{}, false
	}
	var c Control
	if err := json.Unmarshal(raw, &c); err != nil {
		return Control{}, false
	}
	return c, true
}

// WriteControl replaces the control file atomically.
func WriteControl(path string, c Control) error {
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".control-*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// AgentNodeID returns the NodeID of the agent at index i (0-based) of the
// AGENTS list. Agent NodeIDs start at 1.
func AgentNodeID(i int) int32 { return int32(i + 1) }

// LeaderFor is the deterministic Metadata leader of a partition among the
// advertised agents.
func LeaderFor(topic string, partition int32, advertised []int32) int32 {
	if len(advertised) == 0 {
		return -1
	}
	h := xxhash.Sum64String(topic)
	return advertised[(h+uint64(partition))%uint64(len(advertised))]
}

// TopicID is a stable UUID for a topic name.
func TopicID(topic string) [16]byte {
	var id [16]byte
	binary.BigEndian.PutUint64(id[:8], xxhash.Sum64String("id1:"+topic))
	binary.BigEndian.PutUint64(id[8:], xxhash.Sum64String("id2:"+topic))
	return id
}
