package wgo

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
)

func newGroupTestCluster(budgetUnits int64, linger time.Duration, rec *groupFlushRecorder) *ClusterBuffer[routedEncodedTopicPartitionRecords] {
	return NewClusterBuffer[routedEncodedTopicPartitionRecords](bufferPrimary, linger, int32(budgetUnits*groupUnit()), rec.flush, newMetrics(prometheus.NewRegistry()), nil)
}

func TestClusterBuffer_MultiAddNoOverflowSplit(t *testing.T) {
	t.Run("a group per agent stays whole and accounting drains", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec := &groupFlushRecorder{}
			c := newGroupTestCluster(2, time.Millisecond, rec)
			items := groupTestGroup(0, 1, 2)
			items[2].item.nodeID = 2
			var mu sync.Mutex
			done := 0
			for i := range items {
				items[i].done = func(ProduceResult) { mu.Lock(); done++; mu.Unlock() }
			}
			c.multiAddNoOverflowSplit(context.Background(), items)
			assert.Positive(t, c.BufferedRecords())
			c.Close()
			synctest.Wait()
			assert.Equal(t, 3, done)
			assert.ElementsMatch(t, [][]int32{{0, 1}, {2}}, rec.snapshot())
			assert.Zero(t, c.BufferedRecords())
		})
	})

	t.Run("pre-canceled context completes every entry without dispatch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec := &groupFlushRecorder{}
			c := newGroupTestCluster(2, time.Millisecond, rec)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			var (
				mu   sync.Mutex
				errs []error
			)
			items := groupTestGroup(0, 1)
			for i := range items {
				items[i].done = func(res ProduceResult) {
					mu.Lock()
					errs = append(errs, res.err)
					mu.Unlock()
				}
			}
			c.multiAddNoOverflowSplit(ctx, items)
			synctest.Wait()
			mu.Lock()
			assert.Equal(t, []error{context.Canceled, context.Canceled}, errs)
			mu.Unlock()
			c.Close()
			synctest.Wait()
			assert.Empty(t, rec.snapshot())
			assert.Zero(t, c.BufferedRecords())
		})
	})

	t.Run("after close every entry gets errBufferClosed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec := &groupFlushRecorder{}
			c := newGroupTestCluster(2, time.Millisecond, rec)
			c.Close()
			var errs []error
			items := groupTestGroup(0, 1)
			for i := range items {
				items[i].done = func(res ProduceResult) { errs = append(errs, res.err) }
			}
			c.multiAddNoOverflowSplit(context.Background(), items)
			assert.Equal(t, []error{errBufferClosed, errBufferClosed}, errs)
			assert.Zero(t, c.BufferedRecords())
		})
	})

	t.Run("cancel after admission completes entries once and keeps the group whole", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			var (
				mu    sync.Mutex
				calls [][]int32
			)
			c := NewClusterBuffer[routedEncodedTopicPartitionRecords](bufferPrimary, time.Millisecond, int32(2*groupUnit()), func(_ context.Context, _ int32, wire []routedEncodedTopicPartitionRecords) ProduceResult {
				<-release
				mu.Lock()
				defer mu.Unlock()
				var ps []int32
				for _, w := range wire {
					ps = append(ps, w.partition)
				}
				calls = append(calls, ps)
				return ProduceResult{}
			}, newMetrics(prometheus.NewRegistry()), nil)
			ctx, cancel := context.WithCancel(context.Background())
			fired := map[int32]int{}
			items := groupTestGroup(0, 1, 2)
			for i := range items {
				p := items[i].item.partition
				items[i].done = func(ProduceResult) { mu.Lock(); fired[p]++; mu.Unlock() }
			}
			c.multiAddNoOverflowSplit(ctx, items)
			synctest.Wait()
			cancel()
			synctest.Wait()
			mu.Lock()
			assert.Equal(t, map[int32]int{0: 1, 1: 1, 2: 1}, fired)
			mu.Unlock()
			// Records stay accounted until the physical request ends.
			assert.Positive(t, c.BufferedRecords())
			close(release)
			c.Close()
			synctest.Wait()
			mu.Lock()
			assert.Equal(t, map[int32]int{0: 1, 1: 1, 2: 1}, fired)
			assert.Len(t, calls, 1)
			mu.Unlock()
			assert.Zero(t, c.BufferedRecords())
		})
	})
}

// Close racing admission through the cluster buffer: groups are accepted or
// rejected whole, every callback fires once, and the buffered accounting drains.
func TestClusterBuffer_MultiAddNoOverflowSplitRacesClose(t *testing.T) {
	const (
		workers   = 8
		perWorker = 25
		entries   = 3
	)
	for iter := range 100 {
		rec := &markerFlushRecorder{}
		out := newOutcomeLog()
		c := NewClusterBuffer[routedEncodedTopicPartitionRecords](bufferPrimary, time.Millisecond, int32((2*entries+1)*groupUnit()), rec.flush, newMetrics(prometheus.NewRegistry()), nil)
		// A cancellable context exercises the per-entry cancel wrapper too. It is
		// canceled only after everything drained, so it cannot decide an outcome.
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		for w := range workers {
			wg.Go(func() {
				for i := range perWorker {
					c.multiAddNoOverflowSplit(ctx, markedGroup(w*perWorker+i, entries, out))
				}
			})
		}
		rng := rand.New(rand.NewPCG(uint64(iter), 7))
		time.Sleep(time.Duration(rng.IntN(300)) * time.Microsecond)
		c.Close()
		wg.Wait()
		cancel()

		assertGroupsWhole(t, rec.snapshot(), out, workers*perWorker, entries)
		assert.Zero(t, c.BufferedRecords())
	}
}
