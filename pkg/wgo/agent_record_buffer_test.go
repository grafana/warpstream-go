package wgo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// recordingFlush captures every flush invocation made by a buffer. onFlush,
// if set, is called from inside the AgentFlushFunc and may block; its
// returned error becomes the AgentFlushFunc's transport-level error (which
// the buffer fires uniformly on each routed entry's done).
type recordingFlush struct {
	mu    sync.Mutex
	calls []recordingFlushCall

	onFlush func(nodeID int32, records []*kgo.Record) error
}

type recordingFlushCall struct {
	nodeID  int32
	records []*kgo.Record
}

func newRecordingFlush() *recordingFlush {
	return &recordingFlush{}
}

func (r *recordingFlush) Func() AgentFlushFunc[routedTopicPartitionRecords] {
	return func(_ context.Context, nodeID int32, partitions []routedTopicPartitionRecords) ProduceResult {
		var bare []*kgo.Record
		for _, p := range partitions {
			bare = append(bare, p.records...)
		}
		r.mu.Lock()
		r.calls = append(r.calls, recordingFlushCall{nodeID: nodeID, records: bare})
		r.mu.Unlock()
		var err error
		if r.onFlush != nil {
			err = r.onFlush(nodeID, bare)
		}
		return ProduceResult{err: err}
	}
}

// routedToSharedDone groups records by (topic, partition) targeted at a
// uniform destination NodeID; each group's done feeds a shared callback that
// fires exactly once after every group has completed, carrying the first
// error observed (or nil). Used by tests that want "batch-level completion"
// semantics across multiple partitions.
func routedToSharedDone(nodeID int32, records []*kgo.Record, sharedDone func(error)) []promised[routedTopicPartitionRecords] {
	if len(records) == 0 {
		sharedDone(nil)
		return nil
	}
	groups := groupByPartitionForTest(records)
	var (
		mu       sync.Mutex
		pending  = len(groups)
		firstErr error
		fired    bool
	)
	fan := func(res ProduceResult) {
		mu.Lock()
		if res.err != nil && firstErr == nil {
			firstErr = res.err
		}
		pending--
		last := pending == 0 && !fired
		if last {
			fired = true
		}
		final := firstErr
		mu.Unlock()
		if last {
			sharedDone(final)
		}
	}
	return routedToWithDone(nodeID, records, func(_ []*kgo.Record) func(ProduceResult) { return fan })
}

// routedToWithDone groups records by (topic, partition) at nodeID; doneFor
// mints the per-group done.
func routedToWithDone(nodeID int32, records []*kgo.Record, doneFor func([]*kgo.Record) func(ProduceResult)) []promised[routedTopicPartitionRecords] {
	groups := make(map[topicPartition]*promised[routedTopicPartitionRecords])
	var order []topicPartition
	for _, r := range records {
		key := topicPartition{topic: r.Topic, partition: r.Partition}
		g, ok := groups[key]
		if !ok {
			g = &promised[routedTopicPartitionRecords]{
				item: routedTopicPartitionRecords{
					topicPartitionRecords: topicPartitionRecords{topic: r.Topic, partition: r.Partition},
					nodeID:                nodeID,
				},
			}
			groups[key] = g
			order = append(order, key)
		}
		g.item.records = append(g.item.records, r)
	}
	out := make([]promised[routedTopicPartitionRecords], 0, len(order))
	for _, key := range order {
		g := groups[key]
		g.done = doneFor(g.item.records)
		out = append(out, *g)
	}
	return out
}

// groupByPartitionForTest returns the count of distinct (topic, partition)
// groups in records.
func groupByPartitionForTest(records []*kgo.Record) map[topicPartition]struct{} {
	groups := make(map[topicPartition]struct{})
	for _, r := range records {
		groups[topicPartition{topic: r.Topic, partition: r.Partition}] = struct{}{}
	}
	return groups
}

func (r *recordingFlush) snapshot() []recordingFlushCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordingFlushCall, len(r.calls))
	copy(out, r.calls)
	return out
}

func (r *recordingFlush) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func makeRecord(topic string, partition int32, value string) *kgo.Record {
	return &kgo.Record{Topic: topic, Partition: partition, Value: []byte(value)}
}

// singleRouted builds a one-item promised carrying records for a single
// (topic, partition) at nodeID, plus the channel its done resolves on. It is the
// single-item input shared by the Add / MultiAdd parameterized tests.
func singleRouted(nodeID int32, records []*kgo.Record) (promised[routedTopicPartitionRecords], chan error) {
	done := make(chan error, 1)
	return routedToSharedDone(nodeID, records, func(err error) { done <- err })[0], done
}

// TestAgentBuffer_Add runs every single-item enqueue case against both Add and
// MultiAdd (via a one-element slice): each case enqueues one item, so both entry
// points must behave identically.
func TestAgentBuffer_Add(t *testing.T) {
	adders := []struct {
		name string
		add  func(*AgentBuffer[routedTopicPartitionRecords], promised[routedTopicPartitionRecords])
	}{
		{
			"Add",
			func(a *AgentBuffer[routedTopicPartitionRecords], p promised[routedTopicPartitionRecords]) {
				a.Add(p)
			},
		}, {
			"MultiAdd",
			func(a *AgentBuffer[routedTopicPartitionRecords], p promised[routedTopicPartitionRecords]) {
				a.MultiAdd([]promised[routedTopicPartitionRecords]{p})
			},
		},
	}

	for _, adder := range adders {
		t.Run(adder.name, func(t *testing.T) {
			t.Run("linger timer triggers flush", func(t *testing.T) {
				flush := newRecordingFlush()
				m := newMetrics(prometheus.NewPedanticRegistry())
				a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, 20*time.Millisecond, 1<<20, flush.Func(), m)
				t.Cleanup(a.Close)

				p, done := singleRouted(1, []*kgo.Record{makeRecord("t", 0, "v")})
				adder.add(a, p)

				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(time.Second):
					t.Fatal("done callback did not fire after linger expired")
				}
				require.Equal(t, 1, flush.callCount())
				assert.Equal(t, int32(1), flush.snapshot()[0].nodeID)
				assert.Equal(t, float64(1), totalBufferFlushes(m))
			})

			t.Run("batch full triggers immediate flush before linger", func(t *testing.T) {
				flush := newRecordingFlush()
				m := newMetrics(prometheus.NewPedanticRegistry())
				// Cap admits one record's batch but not two, so the first add fits
				// directly and the second overflows the pending batch.
				a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, time.Hour, 150, flush.Func(), m)
				t.Cleanup(a.Close)

				p1, done1 := singleRouted(1, []*kgo.Record{makeRecord("t", 0, string(make([]byte, 50)))})
				adder.add(a, p1)
				p2, done2 := singleRouted(1, []*kgo.Record{makeRecord("t", 0, string(make([]byte, 50)))})
				adder.add(a, p2)

				require.Eventually(t, func() bool { return flush.callCount() >= 1 }, time.Second, 10*time.Millisecond)
				select {
				case err := <-done1:
					require.NoError(t, err)
				case <-time.After(time.Second):
					t.Fatal("first done did not fire after overflow flush")
				}

				a.Close()
				select {
				case err := <-done2:
					require.NoError(t, err)
				case <-time.After(time.Second):
					t.Fatal("second done did not fire after Close")
				}
				assert.Equal(t, float64(2), totalBufferFlushes(m))
			})

			t.Run("close flushes pending batch", func(t *testing.T) {
				flush := newRecordingFlush()
				m := newMetrics(prometheus.NewPedanticRegistry())
				a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 7, time.Hour, 1<<20, flush.Func(), m)

				p, done := singleRouted(1, []*kgo.Record{makeRecord("t", 0, "v")})
				adder.add(a, p)

				require.Equal(t, 0, flush.callCount())
				a.Close()

				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(time.Second):
					t.Fatal("done did not fire after Close")
				}
				require.Equal(t, 1, flush.callCount())
				assert.Equal(t, float64(1), totalBufferFlushes(m))
			})

			t.Run("done propagates flush error", func(t *testing.T) {
				flush := newRecordingFlush()
				boom := errors.New("boom")
				flush.onFlush = func(int32, []*kgo.Record) error { return boom }
				m := newMetrics(prometheus.NewPedanticRegistry())
				a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, 10*time.Millisecond, 1<<20, flush.Func(), m)
				t.Cleanup(a.Close)

				p, done := singleRouted(1, []*kgo.Record{makeRecord("t", 0, "v")})
				adder.add(a, p)

				select {
				case err := <-done:
					require.ErrorIs(t, err, boom)
				case <-time.After(time.Second):
					t.Fatal("done did not fire")
				}
				assert.Equal(t, float64(1), totalBufferFlushes(m))
			})

			t.Run("add after close fails fast", func(t *testing.T) {
				flush := newRecordingFlush()
				m := newMetrics(prometheus.NewPedanticRegistry())
				a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, time.Hour, 1<<20, flush.Func(), m)
				a.Close()

				p, done := singleRouted(1, []*kgo.Record{makeRecord("t", 0, "v")})
				adder.add(a, p)

				select {
				case err := <-done:
					require.ErrorIs(t, err, errBufferClosed)
				case <-time.After(time.Second):
					t.Fatal("done did not fire after add on closed buffer")
				}
				assert.Equal(t, float64(0), totalBufferFlushes(m))
			})

			// A single (topic, partition) item whose records together exceed
			// batchMaxBytes (each record individually under the cap) is split across
			// multiple flushes, each a RecordBatch within the cap — never one
			// oversized batch the broker would reject — and its done fires once.
			t.Run("oversized item splits across flushes, done fires once", func(t *testing.T) {
				const batchMaxBytes = 512
				flush := newRecordingFlush()
				a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, time.Hour, batchMaxBytes, flush.Func(), newMetrics(prometheus.NewPedanticRegistry()))

				records := make([]*kgo.Record, 5)
				for i := range records {
					records[i] = makeRecord("t", 0, string(bytes.Repeat([]byte("x"), 200)))
				}

				var doneCalls int32
				done := make(chan error, 1)
				p := routedToSharedDone(1, records, func(err error) {
					atomic.AddInt32(&doneCalls, 1)
					done <- err
				})[0]
				adder.add(a, p)
				a.Close() // flush whatever remains buffered

				calls := flush.snapshot()
				require.Greater(t, len(calls), 1, "oversized item must be split across multiple flushes")
				flushed := 0
				for _, c := range calls {
					assert.LessOrEqualf(t, actualUncompressedMultiRecordBatchWireSize(c.records), int32(batchMaxBytes),
						"flushed batch must stay within batchMaxBytes")
					flushed += len(c.records)
				}
				assert.Equal(t, len(records), flushed, "every record must be flushed exactly once")

				select {
				case err := <-done:
					assert.NoError(t, err)
				case <-time.After(time.Second):
					t.Fatal("split item's done did not fire")
				}
				assert.Equal(t, int32(1), atomic.LoadInt32(&doneCalls), "done must fire exactly once")
			})

			t.Run("split item reports its own partition's failure from any of its flushes", func(t *testing.T) {
				// Partition-0 is split across flushes. One chunk shares a flush that
				// lands partition-0 and fails partition-1. Partition-0 must still
				// fail when that shared flush is the first result kept.
				const batchMaxBytes = 512
				release := make(chan struct{})
				var (
					mu      sync.Mutex
					layouts [][]int32
				)
				flush := func(_ context.Context, _ int32, parts []routedTopicPartitionRecords) ProduceResult {
					var layout []int32
					for _, p := range parts {
						layout = append(layout, p.partition)
					}
					mu.Lock()
					layouts = append(layouts, layout)
					mu.Unlock()

					sharedWithPartition1 := slices.Contains(layout, 1)
					if !sharedWithPartition1 {
						// Hold partition-0-only flushes until the shared flush has
						// completed every entry, so caller-1's chunk in it
						// resolves first.
						<-release
					}
					topic := kmsg.ProduceResponseTopic{Topic: "t"}
					for _, p := range parts {
						code := kerr.NotLeaderForPartition.Code
						if p.partition == 0 && sharedWithPartition1 {
							code = kerrNoError
						}
						topic.Partitions = append(topic.Partitions, kmsg.ProduceResponseTopicPartition{Partition: p.partition, ErrorCode: code})
					}
					// Every flush leaves a partition failed, so it carries the
					// Hedger's retry-exhausted error alongside the per-partition
					// entries, as the client's flush does.
					return ProduceResult{
						resp: &kmsg.ProduceResponse{Topics: []kmsg.ProduceResponseTopic{topic}},
						err:  fmt.Errorf("%w: %w", kgo.ErrRecordTimeout, kerr.NotLeaderForPartition),
					}
				}
				a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, time.Hour, batchMaxBytes, flush, newMetrics(prometheus.NewPedanticRegistry()))

				caller1 := make(chan error, 1)
				records := make([]*kgo.Record, 5)
				for i := range records {
					records[i] = makeRecord("t", 0, string(bytes.Repeat([]byte("x"), 200)))
				}
				adder.add(a, routedToWithDone(1, records, func(recs []*kgo.Record) func(ProduceResult) {
					return perPartitionDone("t", 0, recs, func(err error) { caller1 <- err })
				})[0])

				// caller-2's done runs after caller-1's chunk in the shared flush,
				// since the flush completes entries in the order they were added.
				caller2 := make(chan error, 1)
				adder.add(a, routedToWithDone(1, []*kgo.Record{makeRecord("t", 1, "v")}, func(recs []*kgo.Record) func(ProduceResult) {
					return perPartitionDone("t", 1, recs, func(err error) {
						caller2 <- err
						close(release)
					})
				})[0])
				a.Close()

				mu.Lock()
				require.Greater(t, len(layouts), 1, "partition-0 must be split across multiple flushes")
				require.True(t, slices.ContainsFunc(layouts, func(l []int32) bool {
					return slices.Contains(l, 0) && slices.Contains(l, 1)
				}), "caller-2's partition-1 must share a flush with a caller-1 chunk, got %v", layouts)
				mu.Unlock()

				for name, ch := range map[string]chan error{"caller-1": caller1, "caller-2": caller2} {
					select {
					case err := <-ch:
						assert.ErrorIsf(t, err, kgo.ErrRecordTimeout, "%s", name)
						assert.ErrorIsf(t, err, kerr.NotLeaderForPartition, "%s", name)
					case <-time.After(time.Second):
						t.Fatalf("%s's done did not fire", name)
					}
				}
			})

			// Two same-partition adds within one flush window coalesce into a single
			// wire entry (the downstream accumulator rejects duplicate partitions),
			// while each add's done still fires.
			t.Run("same-partition adds coalesce into one wire entry", func(t *testing.T) {
				var (
					mu          sync.Mutex
					flushes     int
					entries     int
					wireRecords int
				)
				flush := func(_ context.Context, _ int32, parts []routedTopicPartitionRecords) ProduceResult {
					mu.Lock()
					flushes++
					entries += len(parts)
					for _, p := range parts {
						wireRecords += len(p.records)
					}
					mu.Unlock()
					return ProduceResult{}
				}
				a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, time.Hour, 1<<20, flush, newMetrics(prometheus.NewPedanticRegistry()))

				p1, done1 := singleRouted(1, []*kgo.Record{makeRecord("t", 0, "a")})
				adder.add(a, p1)
				p2, done2 := singleRouted(1, []*kgo.Record{makeRecord("t", 0, "b")})
				adder.add(a, p2)
				a.Close()

				mu.Lock()
				defer mu.Unlock()
				require.Equal(t, 1, flushes)
				assert.Equal(t, 1, entries, "same-partition adds must coalesce to one wire entry")
				assert.Equal(t, 2, wireRecords, "both records must reach the wire")
				for _, ch := range []chan error{done1, done2} {
					select {
					case err := <-ch:
						assert.NoError(t, err)
					case <-time.After(time.Second):
						t.Fatal("a caller's done did not fire")
					}
				}
			})
		})
	}
}

// TestAgentBuffer_MultiAdd covers behavior specific to the multi-item entry
// point; the single-item cases it shares with Add live in TestAgentBuffer_Add.
func TestAgentBuffer_MultiAdd(t *testing.T) {
	t.Run("empty records: cb fires synchronously with nil", func(t *testing.T) {
		flush := newRecordingFlush()
		m := newMetrics(prometheus.NewPedanticRegistry())
		a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, time.Hour, 1<<20, flush.Func(), m)
		t.Cleanup(a.Close)

		done := make(chan error, 1)
		a.MultiAdd(routedToSharedDone(1, nil, func(err error) { done <- err }))

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(100 * time.Millisecond):
			t.Fatal("cb did not fire for empty Add")
		}
		assert.Equal(t, 0, flush.callCount())
		assert.Equal(t, float64(0), totalBufferFlushes(m))
	})
}

// TestAgentBuffer_NextProduceWireBytes verifies the running wire-byte
// counter matches the bytes kmsg.RecordBatch.AppendTo produces for the
// equivalent batch — across varying record counts, varying timestamps (so
// tsDelta varint widths matter), and varying offsets (so offsetDelta varint
// widths matter). Drift between the counter and the encoder would manifest
// here as an inequality.
func TestAgentBuffer_NextProduceWireBytes(t *testing.T) {
	cases := []struct {
		name    string
		records []*kgo.Record
	}{
		{
			name: "single small record",
			records: []*kgo.Record{
				{Value: []byte("hello"), Timestamp: time.UnixMilli(1_000_000)},
			},
		},
		{
			name: "two records, same timestamp",
			records: []*kgo.Record{
				{Value: []byte("a"), Timestamp: time.UnixMilli(1_000_000)},
				{Value: []byte("b"), Timestamp: time.UnixMilli(1_000_000)},
			},
		},
		{
			name: "many records crossing offsetDelta varint boundary (127→128)",
			records: func() []*kgo.Record {
				out := make([]*kgo.Record, 200)
				for i := range out {
					out[i] = &kgo.Record{
						Value:     []byte("v"),
						Timestamp: time.UnixMilli(1_000_000),
					}
				}
				return out
			}(),
		},
		{
			name: "records crossing tsDelta varlong boundary",
			records: []*kgo.Record{
				{Value: []byte("a"), Timestamp: time.UnixMilli(1_000_000)},
				{Value: []byte("b"), Timestamp: time.UnixMilli(1_000_000 + 64)},
				{Value: []byte("c"), Timestamp: time.UnixMilli(1_000_000 + 8192)},
				{Value: []byte("d"), Timestamp: time.UnixMilli(1_000_000 + 1<<22)},
			},
		},
		{
			name: "records with key, value and headers",
			records: []*kgo.Record{
				{
					Key:   []byte("k1"),
					Value: []byte("v1"),
					Headers: []kgo.RecordHeader{
						{Key: "h1", Value: []byte("v1")},
						{Key: "h2", Value: []byte("v2")},
					},
					Timestamp: time.UnixMilli(1_000_000),
				},
				{
					Key:       []byte("k2-longer"),
					Value:     []byte("v2-longer-value"),
					Timestamp: time.UnixMilli(1_000_050),
				},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Use a never-firing linger and a large cap so Add never flushes,
			// letting us read the running counter for the full batch.
			a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary,
				1,
				time.Hour,
				1<<30,
				func(_ context.Context, _ int32, _ []routedTopicPartitionRecords) ProduceResult {
					return ProduceResult{}
				},
				newMetrics(prometheus.NewPedanticRegistry()),
			)
			t.Cleanup(a.Close)

			a.MultiAdd(routedToSharedDone(1, tc.records, func(error) {}))

			a.mu.Lock()
			running := a.nextProduceWireBytes
			a.mu.Unlock()

			actual := actualUncompressedMultiRecordBatchWireSize(tc.records)
			assert.Equal(t, int64(actual), running)
		})
	}
}

// TestAgentBuffer_NextProduceWireBytes_AfterEarlyFlush guards the early-
// flush branch in Add: after an overflow flushes the pending batch, the running
// counter must reflect only the new batch (a fresh standalone estimate), not
// carry stale bytes from the flushed one.
func TestAgentBuffer_NextProduceWireBytes_AfterEarlyFlush(t *testing.T) {
	flushed := make(chan []*kgo.Record, 1)
	a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary,
		1,
		// Linger long enough that overflow is the only flush trigger we exercise.
		time.Hour,
		// Tight cap: anything beyond ~512 bytes pushes a small batch over.
		512,
		func(_ context.Context, _ int32, partitions []routedTopicPartitionRecords) ProduceResult {
			var recs []*kgo.Record
			for _, p := range partitions {
				recs = append(recs, p.records...)
			}
			flushed <- recs
			return ProduceResult{}
		},
		newMetrics(prometheus.NewPedanticRegistry()),
	)
	t.Cleanup(a.Close)

	// First Add fills most of the cap.
	first := []*kgo.Record{
		{Value: bytes.Repeat([]byte("x"), 200), Timestamp: time.UnixMilli(1_000_000)},
		{Value: bytes.Repeat([]byte("y"), 200), Timestamp: time.UnixMilli(1_000_010)},
	}
	a.MultiAdd(routedToSharedDone(1, first, func(error) {}))

	// Second Add doesn't fit on top of the first → must trigger an early
	// flush of `first` and re-cost as a fresh batch anchored on second[0].
	second := []*kgo.Record{
		{Value: bytes.Repeat([]byte("z"), 200), Timestamp: time.UnixMilli(2_000_000)},
	}
	a.MultiAdd(routedToSharedDone(1, second, func(error) {}))

	// First batch must have been flushed with exactly `first`.
	select {
	case got := <-flushed:
		require.Equal(t, len(first), len(got))
	case <-time.After(time.Second):
		t.Fatal("early flush did not fire")
	}

	// Running counter must equal the actual on-wire bytes for the *new* batch
	// (which only carries `second`, anchored at second[0].Timestamp, offsetDelta=0).
	a.mu.Lock()
	running := a.nextProduceWireBytes
	a.mu.Unlock()

	assert.Equal(t, int64(actualUncompressedMultiRecordBatchWireSize(second)), running)
}

func TestAgentBuffer_Close(t *testing.T) {
	t.Run("idempotent", func(t *testing.T) {
		flush := newRecordingFlush()
		m := newMetrics(prometheus.NewPedanticRegistry())
		a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, time.Hour, 1<<20, flush.Func(), m)

		a.Close()
		a.Close() // second call must not panic or hang
	})

	t.Run("waits for in-flight flush to complete", func(t *testing.T) {
		flush := newRecordingFlush()
		release := make(chan struct{})
		flush.onFlush = func(int32, []*kgo.Record) error {
			<-release
			return nil
		}
		m := newMetrics(prometheus.NewPedanticRegistry())
		a := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, 10*time.Millisecond, 1<<20, flush.Func(), m)

		done := make(chan error, 1)
		a.MultiAdd(routedToSharedDone(1, []*kgo.Record{makeRecord("t", 0, "v")}, func(err error) { done <- err }))

		require.Eventually(t, func() bool { return flush.callCount() == 1 },
			time.Second, 10*time.Millisecond)

		closed := make(chan struct{})
		go func() {
			a.Close()
			close(closed)
		}()

		select {
		case <-closed:
			t.Fatal("Close returned before in-flight flush completed")
		case <-time.After(100 * time.Millisecond):
		}

		close(release)
		select {
		case <-closed:
		case <-time.After(time.Second):
			t.Fatal("Close did not return after flush completed")
		}
		require.NoError(t, <-done)
	})
}

// flushesInFlightSample reads the current sample count and sum off the
// warpstream_produce_flushes_in_flight histogram registered on reg.
func flushesInFlightSample(t *testing.T, reg *prometheus.Registry) (count uint64, sum float64) {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != "warpstream_produce_flushes_in_flight" {
			continue
		}
		require.Len(t, mf.GetMetric(), 1)
		h := mf.GetMetric()[0].GetHistogram()
		return h.GetSampleCount(), h.GetSampleSum()
	}
	t.Fatal("warpstream_produce_flushes_in_flight not registered")
	return 0, 0
}

// TestAgentBuffer_FlushesInFlightHistogram verifies flushesInFlight observes
// the in-flight count at each flush start, and not at completion.
func TestAgentBuffer_FlushesInFlightHistogram(t *testing.T) {
	flush := newRecordingFlush()
	release := make(chan struct{})
	flush.onFlush = func(int32, []*kgo.Record) error {
		<-release
		return nil
	}
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	a1 := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 1, 10*time.Millisecond, 1<<20, flush.Func(), m)
	a2 := NewAgentBuffer[routedTopicPartitionRecords](bufferPrimary, 2, 10*time.Millisecond, 1<<20, flush.Func(), m)

	count, sum := flushesInFlightSample(t, reg)
	require.Zero(t, count)
	require.Zero(t, sum)

	done1 := make(chan error, 1)
	a1.MultiAdd(routedToSharedDone(1, []*kgo.Record{makeRecord("t", 0, "v")}, func(err error) { done1 <- err }))
	require.Eventually(t, func() bool { return flush.callCount() == 1 },
		time.Second, 10*time.Millisecond)

	count, sum = flushesInFlightSample(t, reg)
	assert.EqualValues(t, 1, count, "one flush has started")
	assert.Equal(t, float64(1), sum, "it observed in-flight=1")

	done2 := make(chan error, 1)
	a2.MultiAdd(routedToSharedDone(2, []*kgo.Record{makeRecord("t", 0, "v")}, func(err error) { done2 <- err }))
	require.Eventually(t, func() bool { return flush.callCount() == 2 },
		time.Second, 10*time.Millisecond)

	count, sum = flushesInFlightSample(t, reg)
	assert.EqualValues(t, 2, count, "a second flush started while the first was still blocked")
	assert.Equal(t, float64(3), sum, "second observation is in-flight=2, so sum is 1+2")

	close(release)
	require.NoError(t, <-done1)
	require.NoError(t, <-done2)

	count, sum = flushesInFlightSample(t, reg)
	assert.EqualValues(t, 2, count, "completions are not observed")
	assert.Equal(t, float64(3), sum, "sample is unchanged after both flushes finish")
}

// totalBufferFlushes sums the flush counter over every buffer and reason.
func totalBufferFlushes(m *metrics) float64 {
	var total float64
	for k := range bufferKindCount {
		for r := range flushReasonCount {
			total += testutil.ToFloat64(m.bufferFlushes[k][r])
		}
	}
	return total
}

// flushObservation is what the two histograms recorded for one buffer and reason.
type flushObservation struct {
	count   uint64
	bytes   float64
	records float64
}

func observedFlushes(t *testing.T, m *metrics, kind bufferKind, reason flushReason) flushObservation {
	t.Helper()
	bytesCount, bytesSum := histogramCountSum(t, m.bufferFlushEstimatedBytes[kind][reason].(prometheus.Histogram))
	recordsCount, recordsSum := histogramCountSum(t, m.bufferFlushRecords[kind][reason].(prometheus.Histogram))
	// Both histograms observe each flush once, so their counts agree.
	assert.Equal(t, bytesCount, recordsCount)
	return flushObservation{count: bytesCount, bytes: bytesSum, records: recordsSum}
}

// assertBufferFlushes checks every buffer and reason series: those missing from
// want must be zero in all three metrics, and every counter equals the
// observation count of both histograms. A nil want therefore asserts no flush.
func assertBufferFlushes(t *testing.T, m *metrics, want map[bufferKind]map[flushReason]flushObservation) {
	t.Helper()
	for k := range bufferKindCount {
		for r := range flushReasonCount {
			got := observedFlushes(t, m, k, r)
			assert.Equal(t, float64(got.count), testutil.ToFloat64(m.bufferFlushes[k][r]), "%s/%s", bufferKindLabels[k], flushReasonLabels[r])
			assert.Equal(t, want[k][r], got, "%s/%s", bufferKindLabels[k], flushReasonLabels[r])
		}
	}
}

func primaryFlushes(want map[flushReason]flushObservation) map[bufferKind]map[flushReason]flushObservation {
	return map[bufferKind]map[flushReason]flushObservation{bufferPrimary: want}
}

// assertBufferFlushCounts is assertBufferFlushes for the flush counts alone:
// want holds the expected count per reason for one buffer kind, and every other
// series must be zero.
func assertBufferFlushCounts(t *testing.T, m *metrics, kind bufferKind, want map[flushReason]uint64) {
	t.Helper()
	for k := range bufferKindCount {
		for r := range flushReasonCount {
			var expected uint64
			if k == kind {
				expected = want[r]
			}
			assert.Equal(t, expected, observedFlushes(t, m, k, r).count, "%s/%s", bufferKindLabels[k], flushReasonLabels[r])
			assert.Equal(t, float64(expected), testutil.ToFloat64(m.bufferFlushes[k][r]), "%s/%s", bufferKindLabels[k], flushReasonLabels[r])
		}
	}
}

func TestAgentBuffer_FlushMetrics(t *testing.T) {
	unit := float64(groupUnit())
	tests := []struct {
		name   string
		budget int64 // in units
		linger time.Duration
		add    func(b *AgentBuffer[routedEncodedTopicPartitionRecords])
		// beforeClose and afterClose are the expected metrics before and after Close.
		beforeClose map[flushReason]flushObservation
		afterClose  map[flushReason]flushObservation
	}{
		{
			name: "linger timer fires", budget: 4, linger: 10 * time.Millisecond,
			add: func(b *AgentBuffer[routedEncodedTopicPartitionRecords]) {
				b.multiAddNoOverflowSplit(groupTestGroup(0))
				time.Sleep(10 * time.Millisecond)
			},
			beforeClose: map[flushReason]flushObservation{flushReasonTimeBudgetExceeded: {1, unit, 1}},
			afterClose:  map[flushReason]flushObservation{flushReasonTimeBudgetExceeded: {1, unit, 1}},
		},
		{
			name: "Add flushes the pending items when the next item does not fit", budget: 2, linger: time.Hour,
			add: func(b *AgentBuffer[routedEncodedTopicPartitionRecords]) {
				for p := range int32(3) {
					b.Add(groupTestItem("t", p, groupUnitValue, func(ProduceResult) {}))
				}
			},
			beforeClose: map[flushReason]flushObservation{flushReasonSizeBudgetExceeded: {1, 2 * unit, 2}},
			afterClose: map[flushReason]flushObservation{
				flushReasonSizeBudgetExceeded: {1, 2 * unit, 2},
				flushReasonBufferClosed:       {1, unit, 1},
			},
		},
		{
			// The pending items and the group are separate flushes with the same reason.
			name: "oversized group behind pending items counts two flushes", budget: 2, linger: time.Hour,
			add: func(b *AgentBuffer[routedEncodedTopicPartitionRecords]) {
				b.multiAddNoOverflowSplit(groupTestGroup(5))
				b.multiAddNoOverflowSplit(groupTestGroup(0, 1, 2))
			},
			beforeClose: map[flushReason]flushObservation{flushReasonSizeBudgetExceeded: {2, 4 * unit, 4}},
			afterClose:  map[flushReason]flushObservation{flushReasonSizeBudgetExceeded: {2, 4 * unit, 4}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMetrics(prometheus.NewRegistry())
				b := NewAgentBuffer[routedEncodedTopicPartitionRecords](bufferPrimary, 1, tc.linger, int32(tc.budget*groupUnit()), (&groupFlushRecorder{}).flush, m)
				tc.add(b)
				synctest.Wait()
				assertBufferFlushes(t, m, primaryFlushes(tc.beforeClose))

				b.Close()
				synctest.Wait()
				assertBufferFlushes(t, m, primaryFlushes(tc.afterClose))
			})
		})
	}
}

func TestAgentBuffer_FlushMetricsIgnoreEmptyFlushes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics(prometheus.NewRegistry())
		rec := &groupFlushRecorder{}
		b := NewAgentBuffer[routedEncodedTopicPartitionRecords](bufferPrimary, 1, 10*time.Millisecond, int32(4*groupUnit()), rec.flush, m)
		b.multiAddNoOverflowSplit(nil)
		time.Sleep(time.Second)
		synctest.Wait()
		b.Close()
		b.Close()
		// A rejected admission after Close carries no flush either.
		b.multiAddNoOverflowSplit(groupTestGroup(0))
		synctest.Wait()
		assert.Empty(t, rec.snapshot())
		assertBufferFlushes(t, m, nil)
		assert.Zero(t, totalBufferFlushes(m))
	})
}

// The histograms count every record in an encoded entry and the admission
// estimate of each entry, not the entry count or the merged encoding.
func TestAgentBuffer_FlushMetricsCountRecordsAndAdmissionEstimates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics(prometheus.NewRegistry())
		rec := &groupFlushRecorder{}
		b := NewAgentBuffer[routedEncodedTopicPartitionRecords](bufferHedge, 1, time.Hour, 1<<20, rec.flush, m)

		entry := func(n int, ts ...int64) promised[routedEncodedTopicPartitionRecords] {
			records := make([]*kgo.Record, len(ts))
			for i, t := range ts {
				records[i] = &kgo.Record{Value: make([]byte, n), Timestamp: time.UnixMilli(t)}
			}
			part := newEncodedTopicPartitionRecords("t", 0, records)
			return promised[routedEncodedTopicPartitionRecords]{item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: part, nodeID: 1}, done: func(ProduceResult) {}}
		}
		// Same partition, far apart in time: the flush merges them into one wire
		// entry whose encoding differs from the sum of the two standalone estimates.
		first, second := entry(40, 1000, 1001, 1002), entry(60, 900_000, 900_001)
		want := float64(first.item.uncompressedWireBytes() + second.item.uncompressedWireBytes())
		b.multiAddNoOverflowSplit([]promised[routedEncodedTopicPartitionRecords]{first, second})
		b.Close()
		synctest.Wait()

		// The two entries are merged into one wire entry.
		assert.Equal(t, [][]int32{{0}}, rec.snapshot())
		assertBufferFlushes(t, m, map[bufferKind]map[flushReason]flushObservation{
			bufferHedge: {flushReasonBufferClosed: {1, want, 5}},
		})
	})
}
