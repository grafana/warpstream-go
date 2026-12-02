package wgo

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// groupFlushRecorder records, for every flush, the partitions it carried.
type groupFlushRecorder struct {
	mu    sync.Mutex
	calls [][]int32
}

func (r *groupFlushRecorder) flush(_ context.Context, _ int32, wire []routedEncodedTopicPartitionRecords) ProduceResult {
	parts := make([]int32, len(wire))
	for i, w := range wire {
		parts[i] = w.partition
	}
	slices.Sort(parts)
	r.mu.Lock()
	r.calls = append(r.calls, parts)
	r.mu.Unlock()
	return ProduceResult{}
}

func (r *groupFlushRecorder) snapshot() [][]int32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func groupTestItem(topic string, partition int32, n int, done func(ProduceResult)) promised[routedEncodedTopicPartitionRecords] {
	part := newEncodedTopicPartitionRecords(topic, partition, []*kgo.Record{{Value: make([]byte, n), Timestamp: time.UnixMilli(1000)}})
	return promised[routedEncodedTopicPartitionRecords]{item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: part, nodeID: 1}, done: done}
}

// groupTestGroup builds one entry per partition, each estimated at one unit.
func groupTestGroup(partitions ...int32) []promised[routedEncodedTopicPartitionRecords] {
	out := make([]promised[routedEncodedTopicPartitionRecords], len(partitions))
	for i, p := range partitions {
		out[i] = groupTestItem("t", p, groupUnitValue, func(ProduceResult) {})
	}
	return out
}

const groupUnitValue = 100

func groupUnit() int64 {
	return groupTestItem("t", 0, groupUnitValue, nil).item.uncompressedWireBytes()
}

func newGroupTestBuffer(budgetUnits int64, linger time.Duration, rec *groupFlushRecorder) *AgentBuffer[routedEncodedTopicPartitionRecords] {
	return NewAgentBuffer[routedEncodedTopicPartitionRecords](bufferPrimary, 1, linger, int32(budgetUnits*groupUnit()), rec.flush, newMetrics(prometheus.NewRegistry()))
}

func TestAgentBuffer_MultiAddNoOverflowSplit(t *testing.T) {
	tests := []struct {
		name   string
		budget int64 // in units
		// prefill is added as separate single-entry groups before the group under test.
		prefill [][]int32
		group   []int32
		// flushedBeforeClose is what the buffer dispatched without a linger or Close.
		flushedBeforeClose [][]int32
		// afterClose is every flush once Close drains the rest.
		afterClose [][]int32
		// reasonsBeforeClose and reasonsAfterClose count the flushes by reason at
		// the same two points.
		reasonsBeforeClose map[flushReason]uint64
		reasonsAfterClose  map[flushReason]uint64
	}{
		{
			name: "empty buffer, group fits", budget: 4, group: []int32{0, 1},
			flushedBeforeClose: nil, afterClose: [][]int32{{0, 1}},
			reasonsAfterClose: map[flushReason]uint64{flushReasonBufferClosed: 1},
		},
		{
			name: "fits remaining capacity joins the pending batch", budget: 4, prefill: [][]int32{{5}}, group: []int32{0, 1},
			flushedBeforeClose: nil, afterClose: [][]int32{{0, 1, 5}},
			reasonsAfterClose: map[flushReason]uint64{flushReasonBufferClosed: 1},
		},
		{
			name: "exact fit joins the pending batch", budget: 4, prefill: [][]int32{{5}, {6}}, group: []int32{0, 1},
			flushedBeforeClose: nil, afterClose: [][]int32{{0, 1, 5, 6}},
			reasonsAfterClose: map[flushReason]uint64{flushReasonBufferClosed: 1},
		},
		{
			name: "fits only after a preflush", budget: 4, prefill: [][]int32{{5}, {6}, {7}}, group: []int32{0, 1},
			flushedBeforeClose: [][]int32{{5, 6, 7}}, afterClose: [][]int32{{5, 6, 7}, {0, 1}},
			reasonsBeforeClose: map[flushReason]uint64{flushReasonSizeBudgetExceeded: 1},
			reasonsAfterClose:  map[flushReason]uint64{flushReasonSizeBudgetExceeded: 1, flushReasonBufferClosed: 1},
		},
		{
			name: "oversized group on an empty buffer is flushed alone at once", budget: 2, group: []int32{0, 1, 2},
			flushedBeforeClose: [][]int32{{0, 1, 2}}, afterClose: [][]int32{{0, 1, 2}},
			reasonsBeforeClose: map[flushReason]uint64{flushReasonSizeBudgetExceeded: 1},
			reasonsAfterClose:  map[flushReason]uint64{flushReasonSizeBudgetExceeded: 1},
		},
		{
			name: "oversized group flushes pending contents separately first", budget: 2, prefill: [][]int32{{5}}, group: []int32{0, 1, 2},
			flushedBeforeClose: [][]int32{{5}, {0, 1, 2}}, afterClose: [][]int32{{5}, {0, 1, 2}},
			reasonsBeforeClose: map[flushReason]uint64{flushReasonSizeBudgetExceeded: 2},
			reasonsAfterClose:  map[flushReason]uint64{flushReasonSizeBudgetExceeded: 2},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rec := &groupFlushRecorder{}
				m := newMetrics(prometheus.NewRegistry())
				b := NewAgentBuffer[routedEncodedTopicPartitionRecords](bufferPrimary, 1, time.Hour, int32(tc.budget*groupUnit()), rec.flush, m)
				for _, p := range tc.prefill {
					b.multiAddNoOverflowSplit(groupTestGroup(p...))
				}
				b.multiAddNoOverflowSplit(groupTestGroup(tc.group...))
				synctest.Wait()
				assert.ElementsMatch(t, tc.flushedBeforeClose, rec.snapshot())
				assertBufferFlushCounts(t, m, bufferPrimary, tc.reasonsBeforeClose)
				b.Close()
				synctest.Wait()
				assert.ElementsMatch(t, tc.afterClose, rec.snapshot())
				assertBufferFlushCounts(t, m, bufferPrimary, tc.reasonsAfterClose)
			})
		})
	}
}

func TestAgentBuffer_MultiAddNoOverflowSplitIgnoresInputOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &groupFlushRecorder{}
		b := newGroupTestBuffer(3, time.Hour, rec)
		b.multiAddNoOverflowSplit(groupTestGroup(5, 6))
		b.multiAddNoOverflowSplit(groupTestGroup(2, 1, 0))
		b.Close()
		synctest.Wait()
		assert.ElementsMatch(t, [][]int32{{5, 6}, {0, 1, 2}}, rec.snapshot())
	})
}

func TestAgentBuffer_MultiAddNoOverflowSplitOversizedGroupIsNotJoined(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &groupFlushRecorder{}
		b := newGroupTestBuffer(2, time.Hour, rec)
		b.multiAddNoOverflowSplit(groupTestGroup(0, 1, 2))
		b.multiAddNoOverflowSplit(groupTestGroup(7))
		synctest.Wait()
		assert.Equal(t, [][]int32{{0, 1, 2}}, rec.snapshot())
		b.Close()
		synctest.Wait()
		assert.ElementsMatch(t, [][]int32{{0, 1, 2}, {7}}, rec.snapshot())
	})
}

func TestAgentBuffer_MultiAddNoOverflowSplitOversizedEntryStaysWhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &groupFlushRecorder{}
		b := newGroupTestBuffer(2, time.Hour, rec)
		// A single encoded entry larger than the budget is neither split nor rejected.
		b.multiAddNoOverflowSplit([]promised[routedEncodedTopicPartitionRecords]{groupTestItem("t", 0, 10*groupUnitValue, func(ProduceResult) {})})
		synctest.Wait()
		assert.Equal(t, [][]int32{{0}}, rec.snapshot())
		b.Close()
	})
}

func TestAgentBuffer_MultiAddNoOverflowSplitOversizedResetsLinger(t *testing.T) {
	const linger = 10 * time.Millisecond
	tests := []struct {
		name    string
		prefill bool
	}{
		{name: "empty buffer"},
		{name: "prefilled buffer with a running linger timer", prefill: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rec := &groupFlushRecorder{}
				b := newGroupTestBuffer(2, linger, rec)
				if tc.prefill {
					b.multiAddNoOverflowSplit(groupTestGroup(5))
					b.mu.Lock()
					require.NotNil(t, b.nextProduceFlushTimer)
					b.mu.Unlock()
				}
				b.multiAddNoOverflowSplit(groupTestGroup(0, 1, 2))
				synctest.Wait()

				b.mu.Lock()
				assert.Nil(t, b.nextProduceFlushTimer)
				assert.Empty(t, b.nextProduceItems)
				assert.Zero(t, b.nextProduceRecords)
				assert.Zero(t, b.nextProduceWireBytes)
				b.mu.Unlock()
				flushed := len(rec.snapshot())
				assert.Equal(t, 1+boolToInt(tc.prefill), flushed)

				// No extra flush occurs after stopping the pending timer.
				time.Sleep(2 * linger)
				synctest.Wait()
				assert.Len(t, rec.snapshot(), flushed)

				// A later fitting group gets its own fresh linger.
				b.multiAddNoOverflowSplit(groupTestGroup(7))
				b.mu.Lock()
				assert.NotNil(t, b.nextProduceFlushTimer)
				b.mu.Unlock()
				time.Sleep(linger / 2)
				synctest.Wait()
				assert.Len(t, rec.snapshot(), flushed)
				time.Sleep(linger)
				synctest.Wait()
				assert.Len(t, rec.snapshot(), flushed+1)
				b.mu.Lock()
				assert.Nil(t, b.nextProduceFlushTimer)
				b.mu.Unlock()
				b.Close()
			})
		})
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func TestAgentBuffer_MultiAddNoOverflowSplitJoiningKeepsTheRunningTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const linger = 10 * time.Millisecond
		rec := &groupFlushRecorder{}
		b := newGroupTestBuffer(8, linger, rec)
		b.multiAddNoOverflowSplit(groupTestGroup(5))
		timer, generation := func() (*time.Timer, uint64) {
			b.mu.Lock()
			defer b.mu.Unlock()
			return b.nextProduceFlushTimer, b.nextProduceFlushTimerGeneration
		}()
		time.Sleep(linger / 2)
		b.multiAddNoOverflowSplit(groupTestGroup(0, 1))
		b.mu.Lock()
		assert.Same(t, timer, b.nextProduceFlushTimer)
		assert.Equal(t, generation, b.nextProduceFlushTimerGeneration)
		b.mu.Unlock()
		time.Sleep(linger/2 + time.Millisecond)
		synctest.Wait()
		// The first entry's linger bounds the whole pending batch.
		assert.Equal(t, [][]int32{{0, 1, 5}}, rec.snapshot())
		b.Close()
	})
}

func TestAgentBuffer_MultiAddNoOverflowSplitEmptyIsNoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &groupFlushRecorder{}
		b := newGroupTestBuffer(4, time.Millisecond, rec)
		b.multiAddNoOverflowSplit(nil)
		b.multiAddNoOverflowSplit([]promised[routedEncodedTopicPartitionRecords]{{item: routedEncodedTopicPartitionRecords{}, done: func(ProduceResult) { t.Error("done must not fire") }}})
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Empty(t, rec.snapshot())
		b.mu.Lock()
		assert.Nil(t, b.nextProduceFlushTimer)
		b.mu.Unlock()
		b.Close()
	})
}

func TestAgentBuffer_MultiAddNoOverflowSplitAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &groupFlushRecorder{}
		b := newGroupTestBuffer(4, time.Millisecond, rec)
		b.Close()
		var errs []error
		items := groupTestGroup(0, 1, 2)
		for i := range items {
			items[i].done = func(res ProduceResult) { errs = append(errs, res.err) }
		}
		b.multiAddNoOverflowSplit(items)
		assert.Equal(t, []error{errBufferClosed, errBufferClosed, errBufferClosed}, errs)
		assert.Empty(t, rec.snapshot())
	})
}

// markerFlushRecorder records, per flush, the marker of every record carried.
type markerFlushRecorder struct {
	mu    sync.Mutex
	calls [][]string
}

func (r *markerFlushRecorder) flush(_ context.Context, _ int32, wire []routedEncodedTopicPartitionRecords) ProduceResult {
	var markers []string
	for _, w := range wire {
		for _, rec := range decodeBatch(w.encoded) {
			markers = append(markers, string(bytes.TrimRight(rec.Value, "\x00")))
		}
	}
	r.mu.Lock()
	r.calls = append(r.calls, markers)
	r.mu.Unlock()
	return ProduceResult{}
}

func (r *markerFlushRecorder) snapshot() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

// outcomeLog counts every entry's callbacks and keeps their errors.
type outcomeLog struct {
	mu   sync.Mutex
	errs map[string][]error
}

func newOutcomeLog() *outcomeLog { return &outcomeLog{errs: map[string][]error{}} }

func (o *outcomeLog) record(marker string, res ProduceResult) {
	o.mu.Lock()
	o.errs[marker] = append(o.errs[marker], res.err)
	o.mu.Unlock()
}

func groupMarker(g, entry int) string { return fmt.Sprintf("g%03d-e%d", g, entry) }

// markedGroup builds group g with one entry per partition, each carrying a
// unique marker value of the standard entry size.
func markedGroup(g, entries int, out *outcomeLog) []promised[routedEncodedTopicPartitionRecords] {
	items := make([]promised[routedEncodedTopicPartitionRecords], entries)
	for e := range entries {
		marker := groupMarker(g, e)
		value := make([]byte, groupUnitValue)
		copy(value, marker)
		part := newEncodedTopicPartitionRecords("t", int32(g*entries+e), []*kgo.Record{{Value: value, Timestamp: time.UnixMilli(1000)}})
		items[e] = promised[routedEncodedTopicPartitionRecords]{
			item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: part, nodeID: 1},
			done: func(res ProduceResult) { out.record(marker, res) },
		}
	}
	return items
}

// assertGroupsWhole checks, for every group, that all of its markers appear
// exactly once and in one flush (accepted), or nowhere (rejected with
// errBufferClosed), that each entry's callback fired exactly once, and that
// every entry of a group got the same outcome. It returns the number of
// accepted and rejected groups.
func assertGroupsWhole(t *testing.T, calls [][]string, out *outcomeLog, groups, entries int) (accepted, rejected int) {
	t.Helper()
	seenIn := map[string][]int{}
	for i, call := range calls {
		for _, m := range call {
			seenIn[m] = append(seenIn[m], i)
		}
	}
	out.mu.Lock()
	defer out.mu.Unlock()
	for g := range groups {
		var flushes []int
		var outcomes []error
		for e := range entries {
			m := groupMarker(g, e)
			if !assert.Lenf(t, out.errs[m], 1, "entry %s must complete exactly once", m) {
				continue
			}
			outcomes = append(outcomes, out.errs[m][0])
			flushes = append(flushes, seenIn[m]...)
			if out.errs[m][0] == nil {
				assert.Lenf(t, seenIn[m], 1, "accepted entry %s must be carried exactly once", m)
			}
		}
		if len(outcomes) != entries {
			continue
		}
		if outcomes[0] == nil {
			accepted++
			for e, err := range outcomes {
				assert.NoErrorf(t, err, "group %d entry %d", g, e)
			}
			// Every entry appears exactly once, all in the same flush.
			if assert.Lenf(t, flushes, entries, "group %d: each entry must be carried exactly once", g) {
				for _, f := range flushes {
					assert.Equalf(t, flushes[0], f, "group %d split across flushes %v", g, flushes)
				}
			}
			continue
		}
		rejected++
		for e, err := range outcomes {
			assert.ErrorIsf(t, err, errBufferClosed, "group %d entry %d", g, e)
		}
		assert.Emptyf(t, flushes, "rejected group %d must not reach any flush", g)
	}
	return accepted, rejected
}

func newMarkerBuffer(budgetUnits int64, linger time.Duration, rec *markerFlushRecorder) *AgentBuffer[routedEncodedTopicPartitionRecords] {
	return NewAgentBuffer[routedEncodedTopicPartitionRecords](bufferPrimary, 1, linger, int32(budgetUnits*groupUnit()), rec.flush, newMetrics(prometheus.NewRegistry()))
}

func TestAgentBuffer_MultiAddNoOverflowSplitConcurrentGroupsStayWhole(t *testing.T) {
	const groups, entries = 40, 4
	synctest.Test(t, func(t *testing.T) {
		rec := &markerFlushRecorder{}
		out := newOutcomeLog()
		// Not a multiple of the group size, so overflow falls inside a group.
		b := newMarkerBuffer(3*entries-1, time.Millisecond, rec)
		var wg sync.WaitGroup
		for g := range groups {
			wg.Go(func() { b.multiAddNoOverflowSplit(markedGroup(g, entries, out)) })
		}
		wg.Wait()
		b.Close()
		synctest.Wait()

		accepted, rejected := assertGroupsWhole(t, rec.snapshot(), out, groups, entries)
		assert.Equal(t, groups, accepted)
		assert.Zero(t, rejected)
	})
}

// Admission racing the linger timer: groups arrive around the moment the timer
// fires, and each must land in exactly one flush, whole. This is stress
// coverage: it does not force a particular lock-contention interleaving.
func TestAgentBuffer_MultiAddNoOverflowSplitRacesLingerTimer(t *testing.T) {
	const (
		workers   = 8
		perWorker = 40
		entries   = 3
		linger    = 100 * time.Microsecond
	)
	for iter := range 20 {
		rec := &markerFlushRecorder{}
		out := newOutcomeLog()
		// Room for every group: only the timer (and Close) ever flushes.
		b := newMarkerBuffer(workers*perWorker*entries, linger, rec)
		var wg sync.WaitGroup
		for w := range workers {
			wg.Go(func() {
				rng := rand.New(rand.NewPCG(uint64(iter), uint64(w)))
				for i := range perWorker {
					b.multiAddNoOverflowSplit(markedGroup(w*perWorker+i, entries, out))
					time.Sleep(time.Duration(rng.IntN(200)) * time.Microsecond)
				}
			})
		}
		wg.Wait()
		b.Close()

		accepted, rejected := assertGroupsWhole(t, rec.snapshot(), out, workers*perWorker, entries)
		assert.Equal(t, workers*perWorker, accepted)
		assert.Zero(t, rejected)
	}
}

// Admission racing Close: every group is either drained whole by Close or
// rejected whole, never half of each.
func TestAgentBuffer_MultiAddNoOverflowSplitRacesClose(t *testing.T) {
	const (
		workers   = 8
		perWorker = 25
		entries   = 3
	)
	for iter := range 100 {
		rec := &markerFlushRecorder{}
		out := newOutcomeLog()
		// Overflow falls inside a group while Close is arriving.
		b := newMarkerBuffer(2*entries+1, time.Millisecond, rec)
		var wg sync.WaitGroup
		for w := range workers {
			wg.Go(func() {
				for i := range perWorker {
					b.multiAddNoOverflowSplit(markedGroup(w*perWorker+i, entries, out))
				}
			})
		}
		rng := rand.New(rand.NewPCG(uint64(iter), 99))
		time.Sleep(time.Duration(rng.IntN(300)) * time.Microsecond)
		b.Close()
		wg.Wait()

		// Accepted and rejected counts depend on scheduler timing, so only the
		// per-group invariants are asserted.
		assertGroupsWhole(t, rec.snapshot(), out, workers*perWorker, entries)
	}
}
