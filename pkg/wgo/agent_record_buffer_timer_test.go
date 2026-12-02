package wgo

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// forceTimerFlush uses the current generation. To test an old callback,
// call timerFlush with its saved generation.
func forceTimerFlush[W routedBatch[W]](b *AgentBuffer[W]) {
	b.mu.Lock()
	generation := b.nextProduceFlushTimerGeneration
	b.mu.Unlock()
	b.timerFlush(generation)
}

type staleTimerHarness struct {
	rec     *groupFlushRecorder
	metrics *metrics
	buffer  *AgentBuffer[routedEncodedTopicPartitionRecords]
	unit    float64

	mu    sync.Mutex
	dones map[int32]int
}

func newStaleTimerHarness(kind bufferKind, budgetUnits int64, linger time.Duration) *staleTimerHarness {
	h := &staleTimerHarness{rec: &groupFlushRecorder{}, metrics: newMetrics(prometheus.NewRegistry()), unit: float64(groupUnit()), dones: map[int32]int{}}
	h.buffer = NewAgentBuffer[routedEncodedTopicPartitionRecords](kind, 1, linger, int32(budgetUnits*groupUnit()), h.rec.flush, h.metrics)
	return h
}

func (h *staleTimerHarness) items(partitions ...int32) []promised[routedEncodedTopicPartitionRecords] {
	out := make([]promised[routedEncodedTopicPartitionRecords], len(partitions))
	for i, p := range partitions {
		out[i] = groupTestItem("t", p, groupUnitValue, func(ProduceResult) {
			h.mu.Lock()
			h.dones[p]++
			h.mu.Unlock()
		})
	}
	return out
}

func (h *staleTimerHarness) add(partitions ...int32) {
	for _, p := range h.items(partitions...) {
		h.buffer.Add(p)
	}
}

func (h *staleTimerHarness) multiAdd(partitions ...int32) { h.buffer.MultiAdd(h.items(partitions...)) }

func (h *staleTimerHarness) group(partitions ...int32) {
	h.buffer.multiAddNoOverflowSplit(h.items(partitions...))
}

func (h *staleTimerHarness) timer() (*time.Timer, uint64) {
	h.buffer.mu.Lock()
	defer h.buffer.mu.Unlock()
	return h.buffer.nextProduceFlushTimer, h.buffer.nextProduceFlushTimerGeneration
}

func (h *staleTimerHarness) pendingRecords() int {
	h.buffer.mu.Lock()
	defer h.buffer.mu.Unlock()
	return h.buffer.nextProduceRecords
}

func (h *staleTimerHarness) assertDoneOnce(t *testing.T, partitions ...int32) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, p := range partitions {
		assert.Equal(t, 1, h.dones[p], "partition %d", p)
	}
	assert.Len(t, h.dones, len(partitions))
}

func (h *staleTimerHarness) assertFlushes(t *testing.T, kind bufferKind, want map[flushReason]flushObservation) {
	t.Helper()
	assertBufferFlushes(t, h.metrics, map[bufferKind]map[flushReason]flushObservation{kind: want})
}

func TestAgentBuffer_TimerFlushIgnoresCallbackOfReplacedTimer(t *testing.T) {
	const linger = 10 * time.Millisecond
	// Each path admits A, then B. B overflows the budget (4 units), so the
	// pending contents flush for size and the remainder starts a new timer.
	// Add and MultiAdd admit entries one by one, so the first B entry still fits.
	tests := []struct {
		name    string
		admit   func(h *staleTimerHarness, partitions ...int32)
		flushed [][]int32 // the size flush, then the later time flush
		tail    []int32
	}{
		{name: "Add", admit: (*staleTimerHarness).add, flushed: [][]int32{{0, 1, 2, 3}, {4}}, tail: []int32{4}},
		{name: "MultiAdd", admit: (*staleTimerHarness).multiAdd, flushed: [][]int32{{0, 1, 2, 3}, {4}}, tail: []int32{4}},
		{name: "whole group", admit: (*staleTimerHarness).group, flushed: [][]int32{{0, 1, 2}, {3, 4}}, tail: []int32{3, 4}},
	}
	for _, kind := range []bufferKind{bufferPrimary, bufferHedge} {
		for _, tc := range tests {
			t.Run(bufferKindLabels[kind]+" buffer, "+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newStaleTimerHarness(kind, 4, linger)
					defer h.buffer.Close()

					tc.admit(h, 0, 1, 2)
					_, oldGeneration := h.timer()
					// Give B a later deadline than A.
					time.Sleep(3 * linger / 4)
					tc.admit(h, 3, 4)
					newTimer, newGeneration := h.timer()
					require.NotNil(t, newTimer)
					require.NotEqual(t, oldGeneration, newGeneration)
					synctest.Wait()
					require.Equal(t, [][]int32{tc.flushed[0]}, h.rec.snapshot())

					// Run the old callback after the replacement timer starts.
					h.buffer.timerFlush(oldGeneration)
					synctest.Wait()
					timer, generation := h.timer()
					assert.Same(t, newTimer, timer)
					assert.Equal(t, newGeneration, generation)
					assert.Equal(t, len(tc.tail), h.pendingRecords())
					assert.Equal(t, [][]int32{tc.flushed[0]}, h.rec.snapshot())
					h.assertFlushes(t, kind, map[flushReason]flushObservation{
						flushReasonSizeBudgetExceeded: {1, float64(len(tc.flushed[0])) * h.unit, float64(len(tc.flushed[0]))},
					})

					// B stays pending past A's deadline and flushes at its own.
					time.Sleep(linger / 4)
					synctest.Wait()
					assert.Equal(t, len(tc.tail), h.pendingRecords())
					assert.Len(t, h.rec.snapshot(), 1)
					time.Sleep(linger / 2)
					synctest.Wait()
					assert.Equal(t, len(tc.tail), h.pendingRecords())
					time.Sleep(linger / 4)
					synctest.Wait()
					assert.Equal(t, tc.flushed, h.rec.snapshot())
					assert.Zero(t, h.pendingRecords())
					h.assertFlushes(t, kind, map[flushReason]flushObservation{
						flushReasonSizeBudgetExceeded: {1, float64(len(tc.flushed[0])) * h.unit, float64(len(tc.flushed[0]))},
						flushReasonTimeBudgetExceeded: {1, float64(len(tc.flushed[1])) * h.unit, float64(len(tc.flushed[1]))},
					})
					h.assertDoneOnce(t, 0, 1, 2, 3, 4)
				})
			})
		}
	}
}

func TestAgentBuffer_TimerFlushIgnoresSeveralReplacedTimers(t *testing.T) {
	const linger = 10 * time.Millisecond
	for _, reversed := range []bool{false, true} {
		name := "oldest first"
		if reversed {
			name = "newest first"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newStaleTimerHarness(bufferHedge, 2, linger)
				defer h.buffer.Close()

				h.group(0, 1)
				_, first := h.timer()
				h.group(2, 3)
				_, second := h.timer()
				h.group(4, 5)
				currentTimer, third := h.timer()
				require.Len(t, map[uint64]bool{first: true, second: true, third: true}, 3)

				stale := []uint64{first, second}
				if reversed {
					stale = []uint64{second, first}
				}
				for _, generation := range stale {
					h.buffer.timerFlush(generation)
				}
				synctest.Wait()
				timer, generation := h.timer()
				assert.Same(t, currentTimer, timer)
				assert.Equal(t, third, generation)
				assert.Equal(t, 2, h.pendingRecords())
				assert.ElementsMatch(t, [][]int32{{0, 1}, {2, 3}}, h.rec.snapshot())

				time.Sleep(linger)
				synctest.Wait()
				assert.ElementsMatch(t, [][]int32{{0, 1}, {2, 3}, {4, 5}}, h.rec.snapshot())
				h.assertFlushes(t, bufferHedge, map[flushReason]flushObservation{
					flushReasonSizeBudgetExceeded: {2, 4 * h.unit, 4},
					flushReasonTimeBudgetExceeded: {1, 2 * h.unit, 2},
				})
				h.assertDoneOnce(t, 0, 1, 2, 3, 4, 5)
			})
		})
	}
}

func TestAgentBuffer_TimerFlushIgnoresCallbackAfterOversizedGroup(t *testing.T) {
	const linger = 10 * time.Millisecond
	synctest.Test(t, func(t *testing.T) {
		h := newStaleTimerHarness(bufferPrimary, 2, linger)
		defer h.buffer.Close()

		h.group(5)
		_, oldGeneration := h.timer()
		// The prefill and the oversized group flush separately for size.
		h.group(0, 1, 2)
		synctest.Wait()
		// Separate flush goroutines: their recording order is not defined.
		require.ElementsMatch(t, [][]int32{{5}, {0, 1, 2}}, h.rec.snapshot())

		h.group(7)
		timer, generation := h.timer()
		require.NotNil(t, timer)
		h.buffer.timerFlush(oldGeneration)
		synctest.Wait()
		gotTimer, gotGeneration := h.timer()
		assert.Same(t, timer, gotTimer)
		assert.Equal(t, generation, gotGeneration)
		assert.ElementsMatch(t, [][]int32{{5}, {0, 1, 2}}, h.rec.snapshot())

		time.Sleep(linger)
		synctest.Wait()
		assert.ElementsMatch(t, [][]int32{{5}, {0, 1, 2}, {7}}, h.rec.snapshot())
		h.assertFlushes(t, bufferPrimary, map[flushReason]flushObservation{
			flushReasonSizeBudgetExceeded: {2, 4 * h.unit, 4},
			flushReasonTimeBudgetExceeded: {1, h.unit, 1},
		})
		h.assertDoneOnce(t, 5, 0, 1, 2, 7)
	})
}

func TestAgentBuffer_TimerFlushCurrentTimerWinsThenOldCallbackIsIgnored(t *testing.T) {
	const linger = 10 * time.Millisecond
	synctest.Test(t, func(t *testing.T) {
		h := newStaleTimerHarness(bufferPrimary, 4, linger)
		defer h.buffer.Close()

		h.group(0, 1)
		_, first := h.timer()
		time.Sleep(linger)
		synctest.Wait()
		require.Equal(t, [][]int32{{0, 1}}, h.rec.snapshot())

		// The old callback does nothing while the buffer is empty.
		h.buffer.timerFlush(first)
		synctest.Wait()
		assert.Len(t, h.rec.snapshot(), 1)

		// It must also leave the next batch untouched.
		h.group(2)
		timer, second := h.timer()
		require.NotNil(t, timer)
		require.NotEqual(t, first, second)
		h.buffer.timerFlush(first)
		synctest.Wait()
		gotTimer, gotGeneration := h.timer()
		assert.Same(t, timer, gotTimer)
		assert.Equal(t, second, gotGeneration)
		assert.Len(t, h.rec.snapshot(), 1)

		time.Sleep(linger)
		synctest.Wait()
		assert.Equal(t, [][]int32{{0, 1}, {2}}, h.rec.snapshot())
		h.assertFlushes(t, bufferPrimary, map[flushReason]flushObservation{
			flushReasonTimeBudgetExceeded: {2, 3 * h.unit, 3},
		})
		h.assertDoneOnce(t, 0, 1, 2)
	})
}

func TestAgentBuffer_TimerFlushAfterCloseIsNoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newStaleTimerHarness(bufferHedge, 4, time.Hour)
		h.group(0, 1)
		_, generation := h.timer()
		h.buffer.Close()
		synctest.Wait()
		require.Equal(t, [][]int32{{0, 1}}, h.rec.snapshot())

		h.buffer.timerFlush(generation)
		forceTimerFlush(h.buffer)
		synctest.Wait()
		assert.Len(t, h.rec.snapshot(), 1)
		h.assertFlushes(t, bufferHedge, map[flushReason]flushObservation{
			flushReasonBufferClosed: {1, 2 * h.unit, 2},
		})
		h.assertDoneOnce(t, 0, 1)
	})
}

func TestAgentBuffer_TimerFlushZeroLingerFlushesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newStaleTimerHarness(bufferPrimary, 4, 0)
		defer h.buffer.Close()

		h.group(0, 1)
		synctest.Wait()
		assert.Equal(t, [][]int32{{0, 1}}, h.rec.snapshot())
		h.group(2)
		synctest.Wait()
		assert.Equal(t, [][]int32{{0, 1}, {2}}, h.rec.snapshot())
		h.assertFlushes(t, bufferPrimary, map[flushReason]flushObservation{
			flushReasonTimeBudgetExceeded: {2, 3 * h.unit, 3},
		})
		h.assertDoneOnce(t, 0, 1, 2)
	})
}
