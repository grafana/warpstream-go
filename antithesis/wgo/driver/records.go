package main

import (
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"hegel.dev/go/hegel"

	"github.com/grafana/warpstream-go/antithesis/wgo/internal/proto"
)

func fill(seed uint64, n int) []byte {
	b := make([]byte, n)
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	for i := range b {
		b[i] = byte(r.UintN(256))
	}
	return b
}

func drawBytes(tc hegel.TestCase) []byte {
	switch hegel.Draw(tc, hegel.Integers(0, 9)) {
	case 0:
		return nil
	case 1:
		return []byte{}
	default:
		n := hegel.Draw(tc, hegel.Integers(1, 32))
		return fill(hegel.Draw(tc, hegel.Integers[uint64](0, 1<<62)), n)
	}
}

// drawPartition picks the record's topic and partition, mostly valid ones,
// sometimes one Metadata has not reported or never will.
func drawPartition(tc hegel.TestCase, grown int32) (string, int32) {
	switch r := hegel.Draw(tc, hegel.Integers(0, 99)); {
	case r < 80:
		return proto.MainTopic, hegel.Draw(tc, hegel.Integers(int32(0), proto.MainPartitions-1))
	case r < 95:
		if hegel.Draw(tc, hegel.WeightedBooleans(0.8)) {
			return proto.GrowTopic, hegel.Draw(tc, hegel.Integers(int32(0), grown-1))
		}
		return proto.GrowTopic, hegel.Draw(tc, hegel.Integers(grown, proto.GrowMaxPartitions))
	case r < 97:
		return proto.MainTopic, hegel.Draw(tc, hegel.Integers(proto.MainPartitions, proto.MainPartitions+2))
	case r < 98:
		return proto.MainTopic, -1
	default:
		return proto.MissingTopic, hegel.Draw(tc, hegel.Integers(int32(0), 2))
	}
}

// valueSizeFor returns a value size that puts the record's standalone estimate
// at target bytes, or as close below as varint widths allow.
func valueSizeFor(rec *kgo.Record, hookHeader *kgo.RecordHeader, target int64) int {
	probe := *rec
	if hookHeader != nil {
		probe.Headers = append(append([]kgo.RecordHeader(nil), rec.Headers...), *hookHeader)
	}
	probe.Value = nil
	size := int(target - standaloneEstimate(&probe))
	if size < 0 {
		return 0
	}
	for size > 0 {
		probe.Value = make([]byte, size)
		if standaloneEstimate(&probe) <= target {
			return size
		}
		size--
	}
	return 0
}

// newRecord draws one record for client h. The record carries its metadata
// header; the returned op is not yet registered.
func (mc *machine) newRecord(tc hegel.TestCase, h *clientHandle, kind string) *op {
	id := mc.m.nextID.Add(1) - 1
	topic, partition := drawPartition(tc, mc.ctl.grown())
	spec := proto.Spec{ID: id, Topic: topic, Partition: partition, Hooked: h.cfg.hooks}
	spec.Key = drawBytes(tc)
	nh := hegel.Draw(tc, hegel.Integers(0, 3))
	for i := range nh {
		spec.Headers = append(spec.Headers, proto.Header{Key: "h" + strconv.Itoa(i), Value: drawBytes(tc)})
	}
	switch r := hegel.Draw(tc, hegel.Integers(0, 99)); {
	case r < 80:
	case r < 93:
		spec.TimestampMs = time.Now().Add(time.Duration(hegel.Draw(tc, hegel.Integers(-3600, 3600))) * time.Second).UnixMilli()
	case r < 97:
		spec.TimestampMs = hegel.Draw(tc, hegel.Integers[int64](1, 1_000_000))
	default:
		spec.TimestampMs = time.Now().Add(time.Duration(hegel.Draw(tc, hegel.Integers(1, 100_000))) * time.Hour).UnixMilli()
	}

	rec := &kgo.Record{Topic: topic, Partition: partition, Key: spec.Key}
	for _, hd := range spec.Headers {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: hd.Key, Value: hd.Value})
	}
	if spec.TimestampMs != 0 {
		rec.Timestamp = time.UnixMilli(spec.TimestampMs)
	}
	var hookHeader *kgo.RecordHeader
	if h.cfg.hooks {
		hookHeader = &kgo.RecordHeader{Key: proto.HookHeader, Value: []byte(strconv.FormatUint(id, 10))}
	}

	// The metadata header goes on before sizing, since it counts toward the
	// estimate; its length doesn't depend on the value bytes.
	metaIdx := len(rec.Headers)
	rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: proto.MetaHeader, Value: []byte(spec.Meta())})

	seed := hegel.Draw(tc, hegel.Integers[uint64](0, 1<<62))
	var valueLen int
	nilValue := false
	limit := int64(h.cfg.batchMaxBytes)
	switch r := hegel.Draw(tc, hegel.Integers(0, 99)); {
	case r < 5:
		nilValue = true
	case r < 10:
		valueLen = 0
	case r < 70:
		valueLen = hegel.Draw(tc, hegel.Integers(1, 256))
	case r < 85:
		valueLen = hegel.Draw(tc, hegel.Integers(1, max(1, int(limit/4))))
	case r < 95:
		delta := hegel.Draw(tc, hegel.Integers[int64](-3, 3))
		valueLen = valueSizeFor(rec, hookHeader, limit+delta)
	default:
		valueLen = int(limit) + hegel.Draw(tc, hegel.Integers(1, 4096))
	}
	if !nilValue {
		spec.Value = fill(seed, valueLen)
	} else {
		spec.Value = nil
	}
	rec.Value = spec.Value
	rec.Headers[metaIdx].Value = []byte(spec.Meta())

	estimate := rec
	if hookHeader != nil {
		probe := *rec
		probe.Headers = append(append([]kgo.RecordHeader(nil), rec.Headers...), *hookHeader)
		estimate = &probe
	}
	return &op{
		spec:     spec,
		rec:      rec,
		client:   h,
		kind:     kind,
		bound:    h.cfg.resolveBound(),
		tooLarge: standaloneEstimate(estimate) > limit,
	}
}
