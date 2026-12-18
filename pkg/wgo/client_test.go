package wgo

import (
	"bytes"
	"context"
	"math"
	"net"
	"slices"
	"strconv"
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
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/grafana/warpstream-go/pkg/internal/testkafka"
)

// testWarpstreamOpts returns the options used to build a WarpstreamClient
// against a test cluster. Shared so a test can supply its own registry.
func testWarpstreamOpts(clusterAddr, topic string) []Opt {
	return []Opt{
		WithAddress(clusterAddr),
		WithTopic(topic),
		WithClientID("warpstream-test"),
		WithDialTimeout(2 * time.Second),
		WithWriteTimeout(5 * time.Second),
		WithLinger(10 * time.Millisecond),
		WithBatchMaxBytes(1 << 20),
		WithHealthCheckSlowMultiplier(2.0),
		WithHealthCheckMaxSlowFraction(0.3),
		WithHealthCheckFaultyThreshold(0.05),
		WithHealthCheckMaxFaultyFraction(0.3),
		WithHedgerMinHedgeDelay(10 * time.Millisecond),
		WithHedgerMaxHedgeAgents(3),
		WithDemoterProbeInterval(time.Second),
		WithClusterStatsTTL(time.Second),
		WithMetadataRefreshInterval(10 * time.Second),
		WithProduceRequestTimeout(2 * time.Second),
		WithProduceRequestTimeoutOverhead(time.Second),
	}
}

// newTestWarpstreamClient brings up a kfake cluster on an in-memory network and
// wires a WarpstreamClient against it so the whole thing runs inside a
// testing/synctest bubble. It must be called from within synctest.Test. The
// returned VirtualNetwork's DialContext must be passed to any other client
// (e.g. a consumer) so it shares the same in-memory transport.
//
// Extra opts are appended after the shared defaults, so a test can add options
// (e.g. WithHooks) or override a default.
//
// Background refreshes run on the fake clock. t.Cleanup runs inside the bubble
// and Close stops the refresh goroutine before the bubble ends.
func newTestWarpstreamClient(t *testing.T, topic string, numPartitions int32, opts ...Opt) (*WarpstreamClient, *kfake.Cluster, string, *kfake.VirtualNetwork) {
	t.Helper()

	vnet := &kfake.VirtualNetwork{}
	cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topic, testkafka.WithVirtualNetwork(vnet))

	allOpts := append(testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))
	allOpts = append(allOpts, opts...)
	c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), allOpts...)
	require.NoError(t, err)
	t.Cleanup(func() {
		c.Close()
	})
	return c, cluster, clusterAddr, vnet
}

// TestProduceMaxVersions_CapsProduceAndApiVersions checks that the version table
// given to kgo caps Produce at ProduceAPIVersion and ApiVersions at v4.
func TestProduceMaxVersions_CapsProduceAndApiVersions(t *testing.T) {
	v := produceMaxVersions()

	produce, ok := v.LookupMaxKeyVersion(kmsg.Produce.Int16())
	require.True(t, ok)
	assert.Equal(t, ProduceAPIVersion, produce)

	apiVersions, ok := v.LookupMaxKeyVersion(kmsg.ApiVersions.Int16())
	require.True(t, ok)
	assert.Equal(t, apiVersionsMaxVersion, apiVersions)
}

// TestWarpstreamClient_ApiVersionsRequestVersion checks that every ApiVersions
// request the client sends to a broker while producing is at the v4 cap.
func TestWarpstreamClient_ApiVersionsRequestVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const topic = "test-topic"

		vnet := &kfake.VirtualNetwork{}
		cluster, clusterAddr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet))

		// Registered before the client exists, so the first connection is seen too.
		var (
			mu       sync.Mutex
			versions []int16
		)
		cluster.ControlKey(kmsg.ApiVersions.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			mu.Lock()
			versions = append(versions, req.GetVersion())
			mu.Unlock()
			return nil, nil, false
		})

		c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), append(testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		results := c.ProduceSync(t.Context(), []*kgo.Record{
			{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
		})
		require.Len(t, results, 1)
		require.NoError(t, results[0].Err)

		mu.Lock()
		defer mu.Unlock()
		require.NotEmpty(t, versions)
		for _, v := range versions {
			assert.Equal(t, apiVersionsMaxVersion, v)
		}
	})
}

func TestWarpstreamClient_ProduceSync(t *testing.T) {
	const topic = "test-topic"

	t.Run("attempted payload equals the wire counters when every produce succeeds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			// Three records for one partition go out as one merged batch.
			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("a"), Timestamp: time.Now()},
				{Topic: topic, Partition: 0, Value: []byte("b"), Timestamp: time.Now()},
				{Topic: topic, Partition: 0, Value: []byte("c"), Timestamp: time.Now()},
			})
			require.Len(t, results, 3)
			for _, res := range results {
				require.NoError(t, res.Err)
			}

			assert.Equal(t, float64(3), testutil.ToFloat64(c.metrics.produceAttemptRecords[attemptPrimary]))
			assert.Equal(t, testutil.ToFloat64(c.metrics.produceWireRecordsTotal), testutil.ToFloat64(c.metrics.produceAttemptRecords[attemptPrimary]))
			assert.Equal(t, testutil.ToFloat64(c.metrics.produceWireCompressedBytesTotal), testutil.ToFloat64(c.metrics.produceAttemptBytes[attemptPrimary]))
			assert.Positive(t, testutil.ToFloat64(c.metrics.produceAttemptBytes[attemptPrimary]))
			assert.Zero(t, testutil.ToFloat64(c.metrics.produceAttemptRecords[attemptHedge]))
			assert.Zero(t, testutil.ToFloat64(c.metrics.produceAttemptBytes[attemptHedge]))
		})
	})

	t.Run("single record produces and is consumable", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Key: []byte("k"), Value: []byte("v"), Timestamp: time.Now()},
			})
			require.Len(t, results, 1)
			require.NoError(t, results[0].Err)

			// Verify the record landed by consuming it back.
			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topic: {0: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 1)
			assert.Equal(t, []byte("v"), fetches.Records()[0].Value)

			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("record with unset timestamp ships produce time on the wire", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)

			// Produce with a zero Timestamp: the client must stamp the produce
			// time like franz-go.
			before := time.Now()
			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("v")},
			})
			require.Len(t, results, 1)
			require.NoError(t, results[0].Err)

			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topic: {0: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 1)

			got := fetches.Records()[0].Timestamp
			assert.False(t, got.IsZero())
			// Under the fake clock the stamp is captured at the same instant as
			// `before`, so the tolerance is tight.
			assert.WithinDuration(t, before, got, time.Millisecond)
		})
	})

	t.Run("record with set timestamp keeps it on the wire", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)

			// A caller-set Timestamp must reach the wire unchanged, save for the
			// truncation to the millisecond resolution Kafka stores.
			ts := time.Date(2024, 1, 2, 3, 4, 5, 123_456_789, time.UTC)
			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: ts},
			})
			require.Len(t, results, 1)
			require.NoError(t, results[0].Err)

			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topic: {0: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 1)

			assert.WithinDuration(t, ts.Truncate(time.Millisecond), fetches.Records()[0].Timestamp, 0)
		})
	})

	t.Run("unset timestamps in one call share a single produce time", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			// ProduceSync stamps every unset record with one shared now, so records
			// buffered together carry an identical produce timestamp.
			rec1 := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("a")}
			rec2 := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("b")}
			results := c.ProduceSync(t.Context(), []*kgo.Record{rec1, rec2})
			require.Len(t, results, 2)
			require.NoError(t, results[0].Err)
			require.NoError(t, results[1].Err)

			assert.False(t, rec1.Timestamp.IsZero())
			assert.Equal(t, rec1.Timestamp, rec2.Timestamp)
		})
	})

	t.Run("records across two partitions both succeed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 2)

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("a"), Timestamp: time.Now()},
				{Topic: topic, Partition: 1, Value: []byte("b"), Timestamp: time.Now()},
			})
			require.Len(t, results, 2)
			assert.NoError(t, results[0].Err)
			assert.NoError(t, results[1].Err)

			assert.Equal(t, float64(2), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("results preserve input record order", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			records := []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("0"), Timestamp: time.Now()},
				{Topic: topic, Partition: 0, Value: []byte("1"), Timestamp: time.Now()},
				{Topic: topic, Partition: 0, Value: []byte("2"), Timestamp: time.Now()},
			}
			results := c.ProduceSync(t.Context(), records)
			require.Len(t, results, 3)
			for i, r := range results {
				assert.Same(t, records[i], r.Record, "result[%d] must reference input record %d", i, i)
			}
		})
	})

	t.Run("empty input returns nil", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			results := c.ProduceSync(t.Context(), nil)
			assert.Nil(t, results)

			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("record for unknown topic-partition fails fast at the resolver", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: "does-not-exist", Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
			})
			require.Len(t, results, 1)
			require.Error(t, results[0].Err)
			assert.ErrorContains(t, results[0].Err, "no agent assigned")
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			// A rejection is not a failure: produceRecordsFailedTotal stays 0.
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("canceled ctx ends the wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			results := c.ProduceSync(ctx, []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
			})
			require.Len(t, results, 1)
			require.ErrorIs(t, results[0].Err, context.Canceled)

			// A canceled context is a post-dispatch failure, not a rejection.
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedRecordTooLarge)))

			// The caller cancel detaches this wait. The flush keeps its own
			// deadline, and a successful background produce is not a Hedger failure.
			synctest.Wait()
			assertProduceFailures(t, c.metrics, nil)
		})
	})

	t.Run("oversized record fails per-record while ok records succeed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			// BatchMaxBytes is set to 1<<20 (see newTestWarpstreamClient); a 2 MB
			// value exceeds the cap by itself.
			oversize := make([]byte, 2<<20)
			small := []byte("v")

			records := []*kgo.Record{
				{Topic: topic, Partition: 0, Value: oversize, Timestamp: time.Now()},
				{Topic: topic, Partition: 0, Value: small, Timestamp: time.Now()},
			}
			results := c.ProduceSync(t.Context(), records)
			require.Len(t, results, 2)

			// Per-record outcomes preserve input order.
			require.Error(t, results[0].Err)
			assert.ErrorIs(t, results[0].Err, kerr.MessageTooLarge)
			assert.Same(t, records[0], results[0].Record)
			assertProducedRecordFields(t, results[0].Record)

			assert.NoError(t, results[1].Err)
			assert.Same(t, records[1], results[1].Record)
			assertProducedRecordFields(t, results[1].Record)

			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedRecordTooLarge)))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, float64(2), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			// The oversized record is a rejection, not a failure; the ok record succeeds.
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("unroutable partition rejects only its own records", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 2)

			oversize := make([]byte, 2<<20)
			records := []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("a"), Timestamp: time.Now()},
				{Topic: "does-not-exist", Partition: 0, Value: []byte("b"), Timestamp: time.Now()},
				{Topic: topic, Partition: 1, Value: oversize, Timestamp: time.Now()},
				{Topic: topic, Partition: 1, Value: []byte("c"), Timestamp: time.Now()},
			}
			results := c.ProduceSync(t.Context(), records)
			require.Len(t, results, 4)
			assert.NoError(t, results[0].Err)
			assert.ErrorContains(t, results[1].Err, "no agent assigned")
			assert.ErrorIs(t, results[2].Err, kerr.MessageTooLarge)
			assert.NoError(t, results[3].Err)
			for i, r := range results {
				assert.Same(t, records[i], r.Record)
			}

			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedRecordTooLarge)))
			assert.Equal(t, float64(len(records)), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))

			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topic: {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 2)
			got := map[int32]string{}
			for _, r := range fetches.Records() {
				got[r.Partition] = string(r.Value)
			}
			assert.Equal(t, map[int32]string{0: "a", 1: "c"}, got)
		})
	})

	t.Run("partial leader-map drop on a known topic: falls back instead of rejecting the whole batch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 2)

			// Read the real leader and topic UUID that the initial Refresh
			// already found, then rebuild the pool state with partition 1's
			// leader dropped but partition 0's kept — same shape as the real
			// bug, and the topic is still known.
			cands := c.demoter.Candidates(topic, 0, 1)
			require.Len(t, cands, 1)
			leader := cands[0].NodeID
			topicID, ok := c.pool.TopicID(topic)
			require.True(t, ok)

			c.pool.state.Store(&poolState{
				agents:   []int32{leader},
				topicIDs: map[string][16]byte{topic: topicID},
				strategy: newDefaultPartitionAssignmentStrategy([]int32{leader}, map[topicPartition]int32{
					{topic: topic, partition: 0}: leader,
				}, nil, nil, map[string]int32{topic: 2}),
			})

			// Partition 0 (healthy sibling) and partition 1 (dropped leader)
			// in the same call — proves the sibling survives, not just that
			// the dropped partition itself falls back.
			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("a"), Timestamp: time.Now()},
				{Topic: topic, Partition: 1, Value: []byte("b"), Timestamp: time.Now()},
			})
			require.Len(t, results, 2)
			// Before this fix, partition 1 having no candidate would have
			// aborted the whole call, failing partition 0 along with it.
			require.NoError(t, results[0].Err)
			require.NoError(t, results[1].Err)
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))

			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topic: {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 2)
			got := map[int32]string{}
			for _, r := range fetches.Records() {
				got[r.Partition] = string(r.Value)
			}
			assert.Equal(t, map[int32]string{0: "a", 1: "b"}, got)
		})
	})

	t.Run("topic whose every leader was dropped falls back; a sibling topic still routes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const other = "other-topic"
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)

			createReq := kmsg.NewPtrCreateTopicsRequest()
			createReq.Topics = []kmsg.CreateTopicsRequestTopic{{
				Topic:             other,
				NumPartitions:     1,
				ReplicationFactor: 1,
			}}
			_, err := c.Request(t.Context(), createReq)
			require.NoError(t, err)

			// Past Refresh's one-nanosecond metadata cache so the new topic is visible.
			time.Sleep(time.Nanosecond)
			_, err = c.pool.Refresh(t.Context())
			require.NoError(t, err)

			leaderCands := c.demoter.Candidates(other, 0, 1)
			require.Len(t, leaderCands, 1)
			leader := leaderCands[0].NodeID
			wipedID, ok := c.pool.TopicID(topic)
			require.True(t, ok)
			otherID, ok := c.pool.TopicID(other)
			require.True(t, ok)

			// topic lost every leader, so it must hash onto the one live broker.
			// other keeps its leader. A nil candidate for topic would fail both records.
			c.pool.state.Store(&poolState{
				agents:   []int32{leader},
				topicIDs: map[string][16]byte{topic: wipedID, other: otherID},
				strategy: newDefaultPartitionAssignmentStrategy([]int32{leader}, map[topicPartition]int32{
					{topic: other, partition: 0}: leader,
				}, map[string]struct{}{topic: {}}, nil, map[string]int32{topic: 1}),
			})

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("wiped"), Timestamp: time.Now()},
				{Topic: other, Partition: 0, Value: []byte("kept"), Timestamp: time.Now()},
			})
			require.Len(t, results, 2)
			require.NoError(t, results[0].Err)
			require.NoError(t, results[1].Err)
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))

			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topic: {0: kgo.NewOffset().AtStart()},
					other: {0: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 2)
			got := map[string]string{}
			for _, r := range fetches.Records() {
				got[r.Topic] = string(r.Value)
			}
			assert.Equal(t, map[string]string{topic: "wiped", other: "kept"}, got)
		})
	})

	t.Run("partition split across flushes fails when a later flush fails it", func(t *testing.T) {
		// ProduceSync splits partition-A across flushes; one chunk shares a flush
		// with a Produce of partition-B. That flush lands A and fails B, and the
		// later flushes fail A, so A must fail too.
		synctest.Test(t, func(t *testing.T) {
			const numPartitions = 12
			vnet := &kfake.VirtualNetwork{}
			cluster, addr := testkafka.CreateCluster(t, numPartitions, topic, testkafka.WithNumBrokers(3), testkafka.WithVirtualNetwork(vnet))
			opts := append(testWarpstreamOpts(addr, topic),
				WithDialer(vnet.DialContext),
				WithBatchMaxBytes(512),
				// Primary plus one fallback per partition.
				WithHedgerMaxHedgeAgents(2),
				// No hedge race: each flush cascades to its fallbacks only after
				// the primary fails, so the attempt order is deterministic.
				WithHedgerMinHedgeDelay(time.Hour),
			)
			c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), opts...)
			require.NoError(t, err)
			t.Cleanup(c.Close)

			// Two partitions on one primary agent, so they share its buffer, with
			// different fallbacks, so one hedge wave sends them to different
			// agents.
			var partitionA, partitionB, primary, fallbackA int32 = -1, -1, -1, -1
		search:
			for a := range int32(numPartitions) {
				ca := c.demoter.Candidates(topic, a, 2)
				for b := range int32(numPartitions) {
					cb := c.demoter.Candidates(topic, b, 2)
					if a != b && len(ca) == 2 && len(cb) == 2 && ca[0].NodeID == cb[0].NodeID && ca[1].NodeID != cb[1].NodeID {
						partitionA, partitionB, primary, fallbackA = a, b, ca[0].NodeID, ca[1].NodeID
						break search
					}
				}
			}
			require.NotEqual(t, int32(-1), partitionA, "no partition pair shares a primary with different fallbacks")

			var (
				mu               sync.Mutex
				primaryRequests  [][]int32
				fallbackAHits    int
				recordRequestFor = func(node int32, partitions []int32) {
					mu.Lock()
					defer mu.Unlock()
					if node == primary {
						primaryRequests = append(primaryRequests, partitions)
					}
				}
			)
			cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				node := cluster.CurrentNode()
				preq := req.(*kmsg.ProduceRequest)
				presp := preq.ResponseKind().(*kmsg.ProduceResponse)
				presp.Version = preq.Version
				var partitions []int32
				for _, rt := range preq.Topics {
					out := kmsg.ProduceResponseTopic{Topic: rt.Topic, TopicID: rt.TopicID}
					if out.Topic == "" {
						out.Topic = topic
					}
					for _, rp := range rt.Partitions {
						partitions = append(partitions, rp.Partition)
						code := kerr.NotLeaderForPartition.Code
						// Only the first hedge of partition-A (the first flush's)
						// lands.
						if node == fallbackA && rp.Partition == partitionA {
							mu.Lock()
							fallbackAHits++
							if fallbackAHits == 1 {
								code = kerrNoError
							}
							mu.Unlock()
						}
						out.Partitions = append(out.Partitions, kmsg.ProduceResponseTopicPartition{Partition: rp.Partition, ErrorCode: code})
					}
					presp.Topics = append(presp.Topics, out)
				}
				recordRequestFor(node, partitions)
				return presp, nil, true
			})

			// Hold the primary's failure for flushes without partition-B, so the
			// shared flush's result reaches caller-1 first and its hedge of
			// partition-A goes out alone.
			c.SetTestProduceResponseHook(func(ctx context.Context, nodeID int32, resp *kmsg.ProduceResponse, _ error) {
				if nodeID != primary || resp == nil || partitionErrorFromResp(resp, topic, partitionB) != nil {
					return
				}
				select {
				case <-time.After(time.Second):
				case <-ctx.Done():
				}
			})

			caller2 := make(chan error, 1)
			c.Produce(t.Context(), &kgo.Record{Topic: topic, Partition: partitionB, Value: []byte("caller-2")}, func(_ *kgo.Record, err error) {
				caller2 <- err
			})

			caller1Records := make([]*kgo.Record, 5)
			for i := range caller1Records {
				caller1Records[i] = &kgo.Record{Topic: topic, Partition: partitionA, Value: bytes.Repeat([]byte{byte('0' + i)}, 150)}
			}
			caller1Results := c.ProduceSync(t.Context(), caller1Records)

			mu.Lock()
			require.Len(t, primaryRequests, 3, "caller-1's partition-A must go out as three chunks, got %v", primaryRequests)
			// The flushes go out concurrently, so they can reach the agent in any
			// order.
			assert.True(t, slices.ContainsFunc(primaryRequests, func(p []int32) bool {
				return slices.Contains(p, partitionA) && slices.Contains(p, partitionB)
			}), "caller-2's record must share a flush with a caller-1 chunk, got %v", primaryRequests)
			// Three requests: the shared flush's hedge, then each later chunk on
			// its own. Those two chunks are too big to share one hedge batch.
			assert.Equal(t, 3, fallbackAHits)
			mu.Unlock()

			caller2Err := <-caller2
			require.ErrorIs(t, caller2Err, kgo.ErrRecordTimeout)
			require.ErrorIs(t, caller2Err, kerr.NotLeaderForPartition)
			require.Len(t, caller1Results, len(caller1Records))
			for i, res := range caller1Results {
				assert.ErrorIsf(t, res.Err, kgo.ErrRecordTimeout, "caller-1 record %d", i)
				assert.ErrorIsf(t, res.Err, kerr.NotLeaderForPartition, "caller-1 record %d", i)
			}
		})
	})

	t.Run("all unroutable records return without producing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			records := make([]*kgo.Record, 5)
			for i := range records {
				records[i] = &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte{byte('a' + i)}}
			}

			started := time.Now()
			results := c.ProduceSync(t.Context(), records)
			assert.Zero(t, time.Since(started))
			require.Len(t, results, len(records))
			for i, res := range results {
				assert.ErrorContains(t, res.Err, "no agent assigned")
				assert.Same(t, records[i], res.Record)
				assert.True(t, records[i].Timestamp.IsZero())
			}
			assert.Equal(t, float64(len(records)), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
			assert.Equal(t, int64(0), c.BufferedProduceRecords())
		})
	})

	t.Run("repeated routable record pointer fills every input position", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			r := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			other := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("other"), Timestamp: time.Now()}

			results := c.ProduceSync(t.Context(), []*kgo.Record{r, other, r, r})
			require.Len(t, results, 4)
			assert.Same(t, r, results[0].Record)
			assert.NoError(t, results[0].Err)
			assert.Same(t, other, results[1].Record)
			assert.NoError(t, results[1].Err)
			assert.Same(t, r, results[2].Record)
			assert.NoError(t, results[2].Err)
			assert.Same(t, r, results[3].Record)
			assert.NoError(t, results[3].Err)
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("repeated routable record pointer canceled fills every input position", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			r := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}

			results := c.ProduceSync(ctx, []*kgo.Record{r, r})
			require.Len(t, results, 2)
			for i, res := range results {
				assert.Same(t, r, res.Record)
				assert.ErrorIs(t, res.Err, context.Canceled, "result %d", i)
			}
			assert.Equal(t, float64(2), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
			assert.Equal(t, int64(0), c.BufferedProduceRecords())
		})
	})

	t.Run("repeated routable record pointer terminal failure fills every input position", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := &kfake.VirtualNetwork{}
			cluster, addr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet))
			c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), append(
				testWarpstreamOpts(addr, topic),
				WithDialer(vnet.DialContext),
				WithHedgerMaxHedgeAgents(1),
				WithHedgerMinHedgeDelay(time.Hour),
			)...)
			require.NoError(t, err)
			t.Cleanup(c.Close)

			cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				preq := req.(*kmsg.ProduceRequest)
				presp := preq.ResponseKind().(*kmsg.ProduceResponse)
				presp.Version = preq.Version
				for _, rt := range preq.Topics {
					out := kmsg.ProduceResponseTopic{Topic: rt.Topic}
					if out.Topic == "" {
						out.Topic = topic
					}
					for _, rp := range rt.Partitions {
						out.Partitions = append(out.Partitions, kmsg.ProduceResponseTopicPartition{
							Partition: rp.Partition,
							ErrorCode: kerr.NotLeaderForPartition.Code,
						})
					}
					presp.Topics = append(presp.Topics, out)
				}
				return presp, nil, true
			})

			r := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("wire"), Timestamp: time.Now()}
			results := c.ProduceSync(t.Context(), []*kgo.Record{r, r})
			require.Len(t, results, 2)
			for i, res := range results {
				assert.Same(t, r, res.Record)
				assert.ErrorIs(t, res.Err, kgo.ErrRecordTimeout, "result %d", i)
			}
			assert.Equal(t, float64(2), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("repeated routable record pointer stays separate from a routing miss", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			r := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("ok"), Timestamp: time.Now()}
			miss := &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte("m"), Timestamp: time.Now()}

			results := c.ProduceSync(t.Context(), []*kgo.Record{r, miss, r, miss, miss})
			require.Len(t, results, 5)
			assert.Same(t, r, results[0].Record)
			assert.NoError(t, results[0].Err)
			assert.Same(t, miss, results[1].Record)
			assert.ErrorContains(t, results[1].Err, "no agent assigned")
			assert.Same(t, r, results[2].Record)
			assert.NoError(t, results[2].Err)
			assert.Same(t, miss, results[3].Record)
			assert.ErrorContains(t, results[3].Err, "no agent assigned")
			assert.Same(t, miss, results[4].Record)
			assert.ErrorContains(t, results[4].Err, "no agent assigned")
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
			assert.Equal(t, float64(3), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
		})
	})

	t.Run("repeated unroutable record pointer fails every input position", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			r := &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			okRec := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("ok"), Timestamp: time.Now()}

			repeated := c.ProduceSync(t.Context(), []*kgo.Record{r, r})
			require.Len(t, repeated, 2)
			for i, res := range repeated {
				assert.Same(t, r, res.Record)
				assert.ErrorContains(t, res.Err, "no agent assigned", "result %d", i)
			}

			mixed := c.ProduceSync(t.Context(), []*kgo.Record{r, okRec, r})
			require.Len(t, mixed, 3)
			assert.Same(t, r, mixed[0].Record)
			assert.ErrorContains(t, mixed[0].Err, "no agent assigned")
			assert.Same(t, okRec, mixed[1].Record)
			assert.NoError(t, mixed[1].Err)
			assert.Same(t, r, mixed[2].Record)
			assert.ErrorContains(t, mixed[2].Err, "no agent assigned")
			assert.Equal(t, float64(4), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
		})
	})

	t.Run("negative leader rejects only that partition", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 2)
			cands := c.demoter.Candidates(topic, 0, 1)
			require.Len(t, cands, 1)
			leader := cands[0].NodeID
			topicID, ok := c.pool.TopicID(topic)
			require.True(t, ok)

			c.pool.state.Store(&poolState{
				agents:   []int32{leader},
				topicIDs: map[string][16]byte{topic: topicID},
				strategy: newDefaultPartitionAssignmentStrategy([]int32{leader}, map[topicPartition]int32{
					{topic: topic, partition: 0}: leader,
				}, nil, map[topicPartition]struct{}{
					{topic: topic, partition: 1}: {},
				}, nil),
			})

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("kept"), Timestamp: time.Now()},
				{Topic: topic, Partition: 1, Value: []byte("unnamed"), Timestamp: time.Now()},
			})
			require.Len(t, results, 2)
			require.NoError(t, results[0].Err)
			require.ErrorContains(t, results[1].Err, "no agent assigned")
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))

			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topic: {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)
			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 1)
			assert.Equal(t, []byte("kept"), fetches.Records()[0].Value)
			assert.Equal(t, int32(0), fetches.Records()[0].Partition)
		})
	})

	t.Run("empty agent pool rejects every record", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			c.pool.state.Store(&poolState{
				strategy: newDefaultPartitionAssignmentStrategy(nil, nil, nil, nil, nil),
			})

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("a"), Timestamp: time.Now()},
				{Topic: "other", Partition: 0, Value: []byte("b"), Timestamp: time.Now()},
			})
			require.Len(t, results, 2)
			assert.ErrorContains(t, results[0].Err, "no agent assigned")
			assert.ErrorContains(t, results[1].Err, "no agent assigned")
			assert.Equal(t, float64(2), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, int64(0), c.BufferedProduceRecords())
		})
	})

	t.Run("routing miss stays separate from a failed accepted partition", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := &kfake.VirtualNetwork{}
			cluster, addr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet))
			c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), append(
				testWarpstreamOpts(addr, topic),
				WithDialer(vnet.DialContext),
				WithHedgerMaxHedgeAgents(1),
				WithHedgerMinHedgeDelay(time.Hour),
			)...)
			require.NoError(t, err)
			t.Cleanup(c.Close)

			cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				preq := req.(*kmsg.ProduceRequest)
				presp := preq.ResponseKind().(*kmsg.ProduceResponse)
				presp.Version = preq.Version
				for _, rt := range preq.Topics {
					out := kmsg.ProduceResponseTopic{Topic: rt.Topic}
					if out.Topic == "" {
						out.Topic = topic
					}
					for _, rp := range rt.Partitions {
						out.Partitions = append(out.Partitions, kmsg.ProduceResponseTopicPartition{
							Partition: rp.Partition,
							ErrorCode: kerr.NotLeaderForPartition.Code,
						})
					}
					presp.Topics = append(presp.Topics, out)
				}
				return presp, nil, true
			})

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("wire"), Timestamp: time.Now()},
				{Topic: "does-not-exist", Partition: 0, Value: []byte("miss"), Timestamp: time.Now()},
			})
			require.Len(t, results, 2)
			require.ErrorIs(t, results[0].Err, kgo.ErrRecordTimeout)
			assert.NotContains(t, results[0].Err.Error(), "no agent assigned")
			require.ErrorContains(t, results[1].Err, "no agent assigned")
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
		})
	})

	t.Run("accepted group split across flushes completes once beside a routing miss", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := &kfake.VirtualNetwork{}
			cluster, addr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet))
			c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), append(
				testWarpstreamOpts(addr, topic),
				WithDialer(vnet.DialContext),
				WithBatchMaxBytes(512),
			)...)
			require.NoError(t, err)
			t.Cleanup(c.Close)

			var requests atomic.Int32
			cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				requests.Add(1)
				return nil, nil, false
			})

			records := make([]*kgo.Record, 6)
			for i := range 5 {
				records[i] = &kgo.Record{Topic: topic, Partition: 0, Value: bytes.Repeat([]byte{byte('a' + i)}, 150)}
			}
			records[5] = &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte("miss")}
			results := c.ProduceSync(t.Context(), records)
			require.Len(t, results, 6)
			for i := range 5 {
				assert.NoError(t, results[i].Err)
			}
			assert.ErrorContains(t, results[5].Err, "no agent assigned")
			assert.GreaterOrEqual(t, requests.Load(), int32(2))
		})
	})

	t.Run("pre-canceled mixed call keeps the routing error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			miss := &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte("m")}
			results := c.ProduceSync(ctx, []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("a")},
				miss,
			})
			require.Len(t, results, 2)
			require.ErrorIs(t, results[0].Err, context.Canceled)
			require.ErrorContains(t, results[1].Err, "no agent assigned")
			assert.True(t, miss.Timestamp.IsZero())
			assert.Equal(t, int64(0), c.BufferedProduceRecords())
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
		})
	})

	t.Run("mid-flight cancel keeps the routing error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			release := make(chan struct{})
			started := make(chan struct{})
			var once sync.Once
			c.SetTestProduceResponseHook(func(ctx context.Context, _ int32, _ *kmsg.ProduceResponse, _ error) {
				once.Do(func() { close(started) })
				select {
				case <-release:
				case <-ctx.Done():
				}
			})

			ctx, cancel := context.WithCancel(t.Context())
			var results kgo.ProduceResults
			done := make(chan struct{})
			go func() {
				results = c.ProduceSync(ctx, []*kgo.Record{
					{Topic: topic, Partition: 0, Value: []byte("a"), Timestamp: time.Now()},
					{Topic: "does-not-exist", Partition: 0, Value: []byte("m"), Timestamp: time.Now()},
				})
				close(done)
			}()
			<-started
			cancel()
			<-done
			close(release)
			synctest.Wait()

			require.Len(t, results, 2)
			require.ErrorIs(t, results[0].Err, context.Canceled)
			require.ErrorContains(t, results[1].Err, "no agent assigned")
			assert.Equal(t, int64(0), c.BufferedProduceRecords())
		})
	})

	t.Run("closed buffer fails accepted records and keeps routing errors", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			c.buffer.Close()

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("a"), Timestamp: time.Now()},
				{Topic: "does-not-exist", Partition: 0, Value: []byte("m"), Timestamp: time.Now()},
			})
			require.Len(t, results, 2)
			require.ErrorIs(t, results[0].Err, errBufferClosed)
			require.ErrorContains(t, results[1].Err, "no agent assigned")
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
		})
	})
}

// TestWarpstreamClient_TryProduceUsesDirectPath checks that TryProduce goes
// through the client's own produce path, not franz-go's producer.
func TestWarpstreamClient_TryProduceUsesDirectPath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const topic = "test-topic"
		c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
		var direct atomic.Int32
		c.SetTestProduceResponseHook(func(context.Context, int32, *kmsg.ProduceResponse, error) { direct.Add(1) })

		done := make(chan error, 1)
		c.TryProduce(t.Context(), &kgo.Record{Topic: topic, Value: []byte("v")}, func(_ *kgo.Record, err error) { done <- err })
		require.NoError(t, <-done)
		require.Positive(t, direct.Load())

		// A nil promise is a no-op, as in franz-go, on rejection and on completion.
		c.TryProduce(t.Context(), &kgo.Record{Topic: topic, Value: make([]byte, 2<<20)}, nil)
		c.TryProduce(t.Context(), &kgo.Record{Topic: topic, Value: []byte("nil")}, nil)
		c.TryProduce(t.Context(), &kgo.Record{Topic: topic, Value: []byte("v")}, func(_ *kgo.Record, err error) { done <- err })
		require.NoError(t, <-done)
		synctest.Wait()
	})
}

// TestWarpstreamClient_RejectsRawProduce checks that Request and RequestSharded
// refuse produce requests while other raw requests still work.
func TestWarpstreamClient_RejectsRawProduce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, _, _ := newTestWarpstreamClient(t, "test-topic", 1)
		_, err := c.Request(t.Context(), kmsg.NewPtrProduceRequest())
		require.ErrorIs(t, err, errRawProduceUnsupported)
		shards := c.RequestSharded(t.Context(), kmsg.NewPtrProduceRequest())
		require.Len(t, shards, 1)
		require.ErrorIs(t, shards[0].Err, errRawProduceUnsupported)
		_, err = c.Request(t.Context(), kmsg.NewPtrMetadataRequest())
		require.NoError(t, err)
	})
}

func TestWarpstreamClient_RoutingFailureLeavesTimestampUnstamped(t *testing.T) {
	const topic = "test-topic"

	// Routing failures must leave an unset timestamp untouched so a retry gets
	// a fresh produce time. The ID and epoch fields still become -1.
	t.Run("ProduceSync", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			rec := &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte("v")}

			results := c.ProduceSync(t.Context(), []*kgo.Record{rec})
			require.Len(t, results, 1)
			require.Error(t, results[0].Err)
			assert.True(t, rec.Timestamp.IsZero(), "routing failure must not stamp the caller's timestamp")
			assertProducedRecordFields(t, rec)
		})
	})

	t.Run("ProduceSync mixed call stamps only accepted records", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			miss := &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte("m")}
			tooBig := &kgo.Record{Topic: topic, Partition: 0, Value: make([]byte, 2<<20)}
			kept := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
			set := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("set"), Timestamp: kept}
			unset := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("unset")}
			unset2 := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("unset2")}

			results := c.ProduceSync(t.Context(), []*kgo.Record{miss, tooBig, set, unset, unset2})
			require.Len(t, results, 5)
			require.ErrorContains(t, results[0].Err, "no agent assigned")
			require.ErrorIs(t, results[1].Err, kerr.MessageTooLarge)
			require.NoError(t, results[2].Err)
			require.NoError(t, results[3].Err)
			require.NoError(t, results[4].Err)

			assert.True(t, miss.Timestamp.IsZero())
			assert.True(t, tooBig.Timestamp.IsZero())
			assert.True(t, set.Timestamp.Equal(kept))
			assert.False(t, unset.Timestamp.IsZero())
			assert.True(t, unset.Timestamp.Equal(unset2.Timestamp))
		})
	})

	t.Run("Produce", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			rec := &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte("v")}

			var gotErr error
			done := make(chan struct{})
			c.Produce(t.Context(), rec, func(_ *kgo.Record, err error) {
				gotErr = err
				close(done)
			})
			<-done
			require.Error(t, gotErr)
			assert.True(t, rec.Timestamp.IsZero(), "routing failure must not stamp the caller's timestamp")
			assertProducedRecordFields(t, rec)
		})
	})
}

func assertProducedRecordFields(t *testing.T, r *kgo.Record) {
	t.Helper()
	assert.Equal(t, int32(-1), r.LeaderEpoch)
	assert.Equal(t, int64(-1), r.ProducerID)
	assert.Equal(t, int16(-1), r.ProducerEpoch)
}

func TestWarpstreamClient_ProducedRecordFieldsMatchFranzGo(t *testing.T) {
	const topic = "test-topic"

	newFranzClient := func(t *testing.T, clusterAddr string, vnet *kfake.VirtualNetwork) *kgo.Client {
		fc, err := kgo.NewClient(
			kgo.SeedBrokers(clusterAddr),
			kgo.Dialer(vnet.DialContext),
			kgo.DisableIdempotentWrite(),
		)
		require.NoError(t, err)
		t.Cleanup(fc.Close)
		return fc
	}

	assertMatch := func(t *testing.T, franzRec, wgoRec *kgo.Record) {
		t.Helper()
		assert.Equal(t, int32(-1), franzRec.LeaderEpoch)
		assert.Equal(t, int64(-1), franzRec.ProducerID)
		assert.Equal(t, int16(-1), franzRec.ProducerEpoch)
		assert.Equal(t, franzRec.LeaderEpoch, wgoRec.LeaderEpoch)
		assert.Equal(t, franzRec.ProducerID, wgoRec.ProducerID)
		assert.Equal(t, franzRec.ProducerEpoch, wgoRec.ProducerEpoch)
	}

	t.Run("ProduceSync success", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)
			fc := newFranzClient(t, clusterAddr, vnet)

			franzRec := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			require.NoError(t, fc.ProduceSync(t.Context(), franzRec).FirstErr())

			wgoRec := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			wres := c.ProduceSync(t.Context(), []*kgo.Record{wgoRec})
			require.NoError(t, wres[0].Err)

			assertMatch(t, franzRec, wgoRec)
		})
	})

	t.Run("Produce success", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)
			fc := newFranzClient(t, clusterAddr, vnet)

			franzRec := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			require.NoError(t, fc.ProduceSync(t.Context(), franzRec).FirstErr())

			wgoRec := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			done := make(chan error, 1)
			c.Produce(t.Context(), wgoRec, func(_ *kgo.Record, err error) { done <- err })
			require.NoError(t, <-done)

			assertMatch(t, franzRec, wgoRec)
		})
	})

	t.Run("Attrs on success with a compressible payload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)
			fc := newFranzClient(t, clusterAddr, vnet)

			// Repetition makes Snappy smaller than the raw payload.
			value := bytes.Repeat([]byte("compress-me-"), 64)

			franzRec := &kgo.Record{Topic: topic, Partition: 0, Value: value, Timestamp: time.Now()}
			require.NoError(t, fc.ProduceSync(t.Context(), franzRec).FirstErr())

			wgoRec := &kgo.Record{Topic: topic, Partition: 0, Value: value, Timestamp: time.Now()}
			require.NoError(t, c.ProduceSync(t.Context(), []*kgo.Record{wgoRec})[0].Err)

			require.Equal(t, uint8(2), franzRec.Attrs.CompressionType(), "franz-go must snappy-compress this payload")
			assert.Equal(t, franzRec.Attrs, wgoRec.Attrs)
			assert.Equal(t, uint8(2), wgoRec.Attrs.CompressionType())
			assert.Equal(t, int8(0), wgoRec.Attrs.TimestampType())
		})
	})

	t.Run("Attrs on success with an incompressible payload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)
			fc := newFranzClient(t, clusterAddr, vnet)

			// Distinct bytes keep this payload from shrinking with Snappy.
			value := make([]byte, 256)
			for i := range value {
				value[i] = byte(i * 167)
			}

			franzRec := &kgo.Record{Topic: topic, Partition: 0, Value: value, Timestamp: time.Now()}
			require.NoError(t, fc.ProduceSync(t.Context(), franzRec).FirstErr())

			wgoRec := &kgo.Record{Topic: topic, Partition: 0, Value: value, Timestamp: time.Now()}
			require.NoError(t, c.ProduceSync(t.Context(), []*kgo.Record{wgoRec})[0].Err)

			require.Equal(t, uint8(0), franzRec.Attrs.CompressionType(), "franz-go must leave this payload uncompressed")
			assert.Equal(t, franzRec.Attrs, wgoRec.Attrs)
			assert.Equal(t, uint8(0), wgoRec.Attrs.CompressionType())
			assert.Equal(t, int8(0), wgoRec.Attrs.TimestampType())
		})
	})
}

func TestWarpstreamClient_ProducedRecordFieldsOnFailure(t *testing.T) {
	const topic = "test-topic"

	injectPartitionError := func(cluster *kfake.Cluster, errorCode int16) {
		cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
			pr := req.(*kmsg.ProduceRequest)
			resp := pr.ResponseKind().(*kmsg.ProduceResponse)
			resp.Topics = []kmsg.ProduceResponseTopic{{
				Topic:      topic,
				Partitions: []kmsg.ProduceResponseTopicPartition{{Partition: 0, ErrorCode: errorCode}},
			}}
			return resp, nil, true
		})
	}

	t.Run("ProduceSync", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			rec := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			results := c.ProduceSync(ctx, []*kgo.Record{rec})
			require.ErrorIs(t, results[0].Err, context.Canceled)
			assertProducedRecordFields(t, rec)
			// Failed produces preserve the record's existing Attrs, as in franz-go.
			assert.Equal(t, kgo.RecordAttrs{}, rec.Attrs)
		})
	})

	t.Run("Produce", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			rec := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			done := make(chan error, 1)
			c.Produce(ctx, rec, func(_ *kgo.Record, err error) { done <- err })
			require.ErrorIs(t, <-done, context.Canceled)
			assertProducedRecordFields(t, rec)
			assert.Equal(t, kgo.RecordAttrs{}, rec.Attrs)
		})
	})

	// A compressible payload makes an incorrect Attrs update visible even
	// when the broker rejects the batch.
	t.Run("ProduceSync broker error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1)
			injectPartitionError(cluster, kerr.MessageTooLarge.Code)
			rec := &kgo.Record{Topic: topic, Partition: 0, Value: bytes.Repeat([]byte("compress-me-"), 64), Timestamp: time.Now()}
			results := c.ProduceSync(t.Context(), []*kgo.Record{rec})
			// Only failure matters here; the hedger may wrap the broker error.
			require.Error(t, results[0].Err)
			assertProducedRecordFields(t, rec)
			assert.Equal(t, kgo.RecordAttrs{}, rec.Attrs)
		})
	})

	t.Run("Produce broker error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1)
			injectPartitionError(cluster, kerr.MessageTooLarge.Code)
			rec := &kgo.Record{Topic: topic, Partition: 0, Value: bytes.Repeat([]byte("compress-me-"), 64), Timestamp: time.Now()}
			done := make(chan error, 1)
			c.Produce(t.Context(), rec, func(_ *kgo.Record, err error) { done <- err })
			require.Error(t, <-done)
			assertProducedRecordFields(t, rec)
			assert.Equal(t, kgo.RecordAttrs{}, rec.Attrs)
		})
	})

	// A cancellation reported to the caller must leave Attrs unchanged,
	// even if the background produce later succeeds.
	for _, api := range []string{"Produce", "ProduceSync"} {
		t.Run(api+" canceled mid-flight then succeeds leaves Attrs untouched", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

				// Pause after the broker replies so cancellation wins before completion.
				entered := make(chan struct{})
				release := make(chan struct{})
				var once sync.Once
				c.SetTestProduceResponseHook(func(context.Context, int32, *kmsg.ProduceResponse, error) {
					once.Do(func() { close(entered) })
					<-release
				})

				ctx, cancel := context.WithCancel(t.Context())
				// Use a different codec so a late update cannot pass unnoticed.
				seeded := kgo.NewRecordAttrs(kgo.RecordAttrsOpts{Codec: kgo.CompressionCodecType(3)})
				rec := &kgo.Record{Topic: topic, Partition: 0, Value: bytes.Repeat([]byte("compress-me-"), 64), Timestamp: time.Now(), Attrs: seeded}

				errCh := make(chan error, 1)
				switch api {
				case "Produce":
					c.Produce(ctx, rec, func(_ *kgo.Record, err error) { errCh <- err })
				case "ProduceSync":
					go func() { errCh <- c.ProduceSync(ctx, []*kgo.Record{rec})[0].Err }()
				}

				// Wait for dispatch; synctest.Wait alone does not advance the linger timer.
				<-entered
				cancel()
				require.ErrorIs(t, <-errCh, context.Canceled)

				close(release)
				synctest.Wait()

				assert.Equal(t, seeded, rec.Attrs, "a canceled produce must not stamp Attrs even if it then succeeds")
			})
		})
	}
}

func TestWarpstreamClient_Produce(t *testing.T) {
	const topic = "test-topic"

	t.Run("invokes promise once with the same record on success", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			input := &kgo.Record{Topic: topic, Partition: 0, Key: []byte("k"), Value: []byte("v"), Timestamp: time.Now()}
			done := make(chan struct {
				r   *kgo.Record
				err error
			}, 1)
			c.Produce(t.Context(), input, func(r *kgo.Record, err error) {
				done <- struct {
					r   *kgo.Record
					err error
				}{r, err}
			})

			got := <-done
			require.NoError(t, got.err)
			assert.Same(t, input, got.r)
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("invokes promise with error when topic is unknown to the agent pool", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			input := &kgo.Record{Topic: "does-not-exist", Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			done := make(chan error, 1)
			c.Produce(t.Context(), input, func(_ *kgo.Record, err error) {
				done <- err
			})

			err := <-done
			require.Error(t, err)
			assert.ErrorContains(t, err, "no agent assigned")
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			// A rejection is not a failure: produceRecordsFailedTotal stays 0.
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("invokes promise with error when partition is beyond the topic's known partition count", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Partition 100 doesn't exist (topic has 1); before this fix it
			// guessed a fallback agent anyway, surfacing kgo.ErrRecordTimeout
			// instead of a fast rejection.
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			input := &kgo.Record{Topic: topic, Partition: 100, Value: []byte("v"), Timestamp: time.Now()}
			done := make(chan error, 1)
			c.Produce(t.Context(), input, func(_ *kgo.Record, err error) {
				done <- err
			})

			err := <-done
			require.Error(t, err)
			assert.ErrorContains(t, err, "no agent assigned")
			assert.NotErrorIs(t, err, kgo.ErrRecordTimeout)
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("rejects oversized record synchronously with kerr.MessageTooLarge", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			// BatchMaxBytes is 1<<20 in the test client; a 2 MB value exceeds it.
			input := &kgo.Record{Topic: topic, Partition: 0, Value: make([]byte, 2<<20), Timestamp: time.Now()}
			done := make(chan error, 1)
			c.Produce(t.Context(), input, func(r *kgo.Record, err error) {
				assert.Same(t, input, r)
				done <- err
			})

			// The rejection must be synchronous, not buffered: once every goroutine
			// is durably blocked (no virtual time has passed for a linger to fire),
			// the promise must already have resolved.
			synctest.Wait()
			select {
			case err := <-done:
				require.Error(t, err)
				assert.ErrorIs(t, err, kerr.MessageTooLarge)
			default:
				t.Fatal("promise did not fire — rejection must be synchronous, not buffered")
			}
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedRecordTooLarge)))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			// A rejection is not a failure: produceRecordsFailedTotal stays 0.
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
		})
	})

	t.Run("canceled ctx counts a post-dispatch failure, not a rejection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			input := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
			done := make(chan error, 1)
			c.Produce(ctx, input, func(_ *kgo.Record, err error) {
				done <- err
			})

			err := <-done
			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsTotal))
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsFailedTotal))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned)))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedRecordTooLarge)))
		})
	})
}

// TestWarpstreamClient_WriteTimeoutUnblocksStuckProduce verifies that a produce
// to a completely unresponsive agent still returns once the write timeout
// expires — whether or not the caller's context is cancelable, and without it
// being canceled.
func TestWarpstreamClient_WriteTimeoutUnblocksStuckProduce(t *testing.T) {
	const (
		topic = "test-topic"
		// The write timeout is set to its configured floor (the per-attempt
		// timeout), so the stuck attempt's deadline is exactly the write-timeout
		// ceiling. Hedging is disabled so nothing else resolves the produce.
		produceRequestTimeout  = 2 * time.Second
		produceTimeoutOverhead = time.Second
		writeTimeout           = produceRequestTimeout + produceTimeoutOverhead
	)
	opts := []Opt{
		WithWriteTimeout(writeTimeout),
		WithProduceRequestTimeout(produceRequestTimeout),
		WithProduceRequestTimeoutOverhead(produceTimeoutOverhead),
		WithHedgerMinHedgeDelay(time.Hour), // Disable hedging: never fires within the benchmark.
	}

	// wedgeAgent makes every Produce request to the cluster block until the test
	// ends, simulating a completely stuck agent.
	wedgeAgent := func(t *testing.T, cluster *kfake.Cluster) {
		hold := make(chan struct{})
		t.Cleanup(sync.OnceFunc(func() { close(hold) }))
		cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
			<-hold
			return nil, nil, false
		})
	}

	rec := func() *kgo.Record {
		return &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()}
	}

	ctxCases := []struct {
		name string
		make func(t *testing.T) context.Context
	}{
		{"cancelable ctx", func(t *testing.T) context.Context { return t.Context() }},
		{"non-cancelable ctx", func(t *testing.T) context.Context { return context.WithoutCancel(t.Context()) }},
	}

	for _, cc := range ctxCases {
		t.Run(cc.name, func(t *testing.T) {
			t.Run("ProduceSync", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1, opts...)
					wedgeAgent(t, cluster)

					start := time.Now()
					res := c.ProduceSync(cc.make(t), []*kgo.Record{rec()})
					elapsed := time.Since(start)

					require.Len(t, res, 1)
					require.ErrorIs(t, res[0].Err, kgo.ErrRecordTimeout)
					// Returned at the write-timeout ceiling, not hanging.
					assert.GreaterOrEqual(t, elapsed, writeTimeout)
					assert.Less(t, elapsed, writeTimeout+time.Second)
					assertProduceFailures(t, c.metrics, map[produceFailureReason]float64{
						produceFailureReasonWriteTimeout: 1,
					})
					// The stuck attempt was dispatched, so it counts as attempted,
					// but nothing was acked on the wire.
					assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceAttemptRecords[attemptPrimary]))
					assert.Zero(t, testutil.ToFloat64(c.metrics.produceWireRecordsTotal))
				})
			})

			t.Run("Produce", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1, opts...)
					wedgeAgent(t, cluster)

					done := make(chan error, 1)
					c.Produce(cc.make(t), rec(), func(_ *kgo.Record, err error) { done <- err })

					select {
					case err := <-done:
						require.ErrorIs(t, err, kgo.ErrRecordTimeout)
					case <-time.After(5 * time.Second):
						t.Fatal("Produce promise did not fire within the write-timeout bound")
					}
					assertProduceFailures(t, c.metrics, map[produceFailureReason]float64{
						produceFailureReasonWriteTimeout: 1,
					})
				})
			})
		})
	}
}

func TestWarpstreamClient_BufferedProduceBytes(t *testing.T) {
	const topic = "test-topic"

	t.Run("zero before any record is buffered", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			assert.Equal(t, int64(0), c.BufferedProduceBytes())
		})
	})

	t.Run("reflects in-flight bytes while produce is held, drops to zero once it completes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1)

			// Hold the broker's Produce handler so the bytes are observed while a
			// Produce is genuinely outstanding at the broker (flushed, awaiting ack).
			release := make(chan struct{})
			cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
				<-release
				return nil, nil, false
			})

			const value = "in-flight value"
			records := []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte(value), Timestamp: time.Now()},
			}
			produced := make(chan struct{})
			go func() {
				defer close(produced)
				c.ProduceSync(t.Context(), records)
			}()

			// Fire the linger timer so the batch flushes; the Produce then lands at
			// the broker and blocks on <-release. synctest.Wait then settles the
			// flush goroutine + broker, so the counter is exact — no polling.
			time.Sleep(c.cfg.Linger)
			synctest.Wait()
			require.Equal(t, int64(len(value)), c.BufferedProduceBytes())

			// Release the broker; the counter drops back to zero once the produce
			// completes.
			close(release)
			<-produced
			synctest.Wait()
			require.Equal(t, int64(0), c.BufferedProduceBytes())
		})
	})
}

func TestWarpstreamClient_BufferedProduceRecords(t *testing.T) {
	const topic = "test-topic"

	t.Run("zero before any record is buffered", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			assert.Equal(t, int64(0), c.BufferedProduceRecords())
		})
	})

	t.Run("reflects in-flight records while produce is held, drops to zero once it completes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1)

			release := make(chan struct{})
			cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
				<-release
				return nil, nil, false
			})

			records := []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("a"), Timestamp: time.Now()},
				{Topic: topic, Partition: 0, Value: []byte("b"), Timestamp: time.Now()},
				{Topic: topic, Partition: 0, Value: []byte("c"), Timestamp: time.Now()},
			}
			produced := make(chan struct{})
			go func() {
				defer close(produced)
				c.ProduceSync(t.Context(), records)
			}()

			// Fire the linger so the batch flushes and lands at the (held) broker,
			// then settle: the records are now genuinely in-flight.
			time.Sleep(c.cfg.Linger)
			synctest.Wait()
			require.Equal(t, int64(len(records)), c.BufferedProduceRecords())

			close(release)
			<-produced
			synctest.Wait()
			require.Equal(t, int64(0), c.BufferedProduceRecords())
		})
	})
}

func TestWarpstreamClient_Close(t *testing.T) {
	t.Run("close is idempotent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, "test-topic", 1)
			c.Close()
			c.Close()
		})
	})

	t.Run("close flushes pending records", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const topic = "test-topic"
			c, _, clusterAddr, vnet := newTestWarpstreamClient(t, topic, 1)

			// Produce without waiting for the linger.
			doneCh := make(chan error, 1)
			c.buffer.MultiAdd(t.Context(), routedToSharedDone(0, []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
			}, func(err error) { doneCh <- err }))

			c.Close()
			require.NoError(t, <-doneCh)

			// Verify the record landed.
			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topic: {0: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 1)
		})
	})
}

// TestWarpstreamClient_Metrics verifies the metric ownership split: transport
// metrics come from kprom, producer-state metrics are tracked by this client,
// and warpstream-specific metrics carry the warpstream_ prefix — all on one
// registry without a duplicate registration.
func TestWarpstreamClient_Metrics(t *testing.T) {
	const topic = "test-topic"

	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		var vnet kfake.VirtualNetwork
		_, clusterAddr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(&vnet))

		c, err := NewWarpstreamClient(nil, reg, append(testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		results := c.ProduceSync(t.Context(), []*kgo.Record{
			{Topic: topic, Partition: 0, Key: []byte("k"), Value: []byte("v"), Timestamp: time.Now()},
		})
		require.Len(t, results, 1)
		require.NoError(t, results[0].Err)

		// Producer-state metrics, tracked by this client with real values.
		assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceWireRecordsTotal))
		assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceWireBatchesTotal))
		assert.Greater(t, testutil.ToFloat64(c.metrics.produceWireBytesTotal), float64(0))
		assert.Greater(t, testutil.ToFloat64(c.metrics.produceWireCompressedBytesTotal), float64(0))

		// Registered exactly once (kprom's own versions are filtered out), so
		// there's no collision.
		assert.Equal(t, 1, testutil.CollectAndCount(reg, "produce_records_total"))
		assert.Equal(t, 1, testutil.CollectAndCount(reg, "produce_batches_total"))
		assert.Equal(t, 1, testutil.CollectAndCount(reg, "buffered_produce_bytes"))
		assert.Equal(t, 1, testutil.CollectAndCount(reg, "buffered_produce_records_total"))

		// Transport metrics come from kprom and populate on the produce path
		// (the embedded kgo.Client connects to issue the Produce request).
		assert.GreaterOrEqual(t, testutil.CollectAndCount(reg, "connects_total"), 1)

		// Warpstream-specific metrics carry the warpstream_ prefix; the
		// client-boundary record counter is distinct from the wire-level one above.
		assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.produceRecordsTotal))
		assert.Equal(t, 1, testutil.CollectAndCount(reg, "warpstream_produce_records_total"))
		assert.GreaterOrEqual(t, testutil.CollectAndCount(reg, "warpstream_produce_direct_requests_total"), 1)

		// The whole set gathers cleanly: no duplicate registration across kprom,
		// the producer-state metrics, and the warpstream_ metrics.
		_, err = reg.Gather()
		require.NoError(t, err)
	})
}

// TestNewWarpstreamClient_NilRegisterer verifies the client builds and produces
// with a nil registerer (metrics disabled), without panicking.
func TestNewWarpstreamClient_NilRegisterer(t *testing.T) {
	const topic = "test-topic"

	synctest.Test(t, func(t *testing.T) {
		var vnet kfake.VirtualNetwork
		_, clusterAddr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(&vnet))

		var c *WarpstreamClient
		require.NotPanics(t, func() {
			var err error
			c, err = NewWarpstreamClient(nil, nil, append(testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
			require.NoError(t, err)
		})
		t.Cleanup(c.Close)

		// Producing still works; the metric updates are no-ops on unregistered
		// collectors.
		results := c.ProduceSync(t.Context(), []*kgo.Record{
			{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
		})
		require.Len(t, results, 1)
		require.NoError(t, results[0].Err)
	})
}

// TestNewWarpstreamClient_UsesLoggerForEmbeddedClient verifies the logger passed
// to NewWarpstreamClient is installed on the embedded franz-go client. A clean
// produce logs nothing from wgo itself, so any captured output comes from
// franz-go. The logger is at debug because franz-go emits nothing at info+ here.
func TestNewWarpstreamClient_UsesLoggerForEmbeddedClient(t *testing.T) {
	const topic = "test-topic"

	synctest.Test(t, func(t *testing.T) {
		var vnet kfake.VirtualNetwork
		_, clusterAddr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(&vnet))

		var buf lockedBuffer
		logger := kgo.BasicLogger(&buf, kgo.LogLevelDebug, nil)

		c, err := NewWarpstreamClient(logger, prometheus.NewPedanticRegistry(), append(testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		results := c.ProduceSync(t.Context(), []*kgo.Record{
			{Topic: topic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
		})
		require.Len(t, results, 1)
		require.NoError(t, results[0].Err)

		// Let franz-go's goroutines finish logging before inspecting the sink.
		synctest.Wait()
		require.NotEmpty(t, buf.String(), "embedded franz-go client should log through the provided logger")
	})
}

func TestLog(t *testing.T) {
	t.Run("emits when the level is enabled", func(t *testing.T) {
		var buf bytes.Buffer
		log(kgo.BasicLogger(&buf, kgo.LogLevelInfo, nil), kgo.LogLevelInfo, "hello")
		require.Contains(t, buf.String(), "hello")
	})

	t.Run("suppresses when the level is disabled", func(t *testing.T) {
		var buf bytes.Buffer
		log(kgo.BasicLogger(&buf, kgo.LogLevelWarn, nil), kgo.LogLevelInfo, "hello")
		require.Empty(t, buf.String())
	})
}

// produceClient is the minimum surface BenchmarkClient_Produce exercises against
// both kgo.Client and *WarpstreamClient.
type produceClient interface {
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
	Close()
}

func newBenchmarkWarpstreamClient(b *testing.B, topic string, numPartitions int32, numBrokers int, linger time.Duration) *WarpstreamClient {
	b.Helper()

	cluster, addr := testkafka.CreateCluster(b, numPartitions, topic, testkafka.WithNumBrokers(numBrokers))
	b.Cleanup(cluster.Close)

	wsc, err := NewWarpstreamClient(
		nil,
		prometheus.NewPedanticRegistry(),
		WithAddress(addr),
		WithTopic(topic),
		WithClientID("warpstream-bench"),
		WithDialTimeout(2*time.Second),
		WithWriteTimeout(30*time.Second),
		WithLinger(linger),
		WithBatchMaxBytes(16<<20),
		WithHealthCheckSlowMultiplier(2.0),
		WithHealthCheckMaxSlowFraction(0.3),
		WithHealthCheckFaultyThreshold(0.05),
		WithHealthCheckMaxFaultyFraction(0.3),
		WithHedgerMinHedgeDelay(time.Hour),
		WithHedgerMaxHedgeAgents(3),
		WithDemoterProbeInterval(time.Second),
		WithClusterStatsTTL(time.Second),
		WithMetadataRefreshInterval(time.Hour),
		WithProduceRequestTimeout(10*time.Second),
		WithProduceRequestTimeoutOverhead(time.Second),
	)
	require.NoError(b, err)
	b.Cleanup(wsc.Close)
	return wsc
}

func seedBenchmarkAgentStats(wsc *WarpstreamClient, numBrokers int) {
	now := time.Now()
	for nodeID := range numBrokers {
		// Agent stats require activity in two time buckets; seed both so the
		// benchmark measures routing with an active healthy cluster view.
		wsc.tracker.TrackAgentRequest(now.Add(-bucketDuration), int32(nodeID), time.Millisecond, nil)
		wsc.tracker.TrackAgentRequest(now, int32(nodeID), time.Millisecond, nil)
	}
}

func BenchmarkClient_Produce(b *testing.B) {
	benchmarkClientProduce(b, 1024, false)
}

func BenchmarkClient_ProduceSmallPayload(b *testing.B) {
	benchmarkClientProduce(b, 16, false)
}

func BenchmarkClient_ProduceSteadyState(b *testing.B) {
	benchmarkClientProduce(b, 1024, true)
}

func BenchmarkClient_ProduceSmallPayloadSteadyState(b *testing.B) {
	benchmarkClientProduce(b, 16, true)
}

// benchmarkClientProduce stresses Produce() throughput for both backends against
// the same kfake cluster (multi-broker, multi-partition), with many concurrent
// goroutines fanning small records across partitions. To keep the comparison
// apples-to-apples, the franz-go side uses the *kgo.Client embedded in the
// WarpstreamClient — both legs run with identical kgo configuration. The
// custom records/sec metric reports post-completion throughput; combined
// with -benchmem it gives a per-record CPU and allocation profile.
func benchmarkClientProduce(b *testing.B, valueLen int, steadyState bool) {
	const (
		topic         = "bench-topic"
		numPartitions = int32(500)
		numBrokers    = 100
		recordsPerOp  = 100
	)

	wsc := newBenchmarkWarpstreamClient(b, topic, numPartitions, numBrokers, 50*time.Millisecond)
	if steadyState {
		seedBenchmarkAgentStats(wsc, numBrokers)
	}

	// The franz-go leg reuses the kgo.Client embedded in the WarpstreamClient
	// (its produce path is unaffected by the wrapping logic), so both legs
	// share the exact same kgo configuration, broker set, and metadata view.
	cases := []struct {
		name   string
		client produceClient
	}{
		{name: "kgo", client: wsc.kc},
		{name: "warpstream", client: wsc},
	}

	// ctxCases exercises both produce ctx paths: a non-cancelable ctx
	// (context.Background) skips the per-record ctx-cancel watch, while a
	// cancelable ctx — never canceled here, so every produce still completes via
	// the flush — pays for the AfterFunc watch and its once-gates.
	ctxCases := []struct {
		name string
		make func(b *testing.B) context.Context
	}{
		{"noncancelable", func(*testing.B) context.Context { return context.Background() }},
		{"cancelable", func(b *testing.B) context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			b.Cleanup(cancel) // canceled only after wg.Wait, never mid-produce
			return ctx
		}},
	}

	value := make([]byte, valueLen)
	for _, tc := range cases {
		for _, cc := range ctxCases {
			b.Run(tc.name+"/"+cc.name, func(b *testing.B) {
				p := tc.client
				ctx := cc.make(b)
				var (
					wg        sync.WaitGroup
					partition atomic.Int32
				)

				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						wg.Add(recordsPerOp)
						for i := 0; i < recordsPerOp; i++ {
							pid := partition.Add(1) % numPartitions
							rec := &kgo.Record{
								Topic:     topic,
								Partition: pid,
								Value:     value,
							}
							p.Produce(ctx, rec, func(*kgo.Record, error) { wg.Done() })
						}
					}
				})
				wg.Wait()
				b.StopTimer()

				b.ReportMetric(float64(b.N*recordsPerOp)/b.Elapsed().Seconds(), "records/sec")
			})
		}
	}
}

// BenchmarkClient_ProduceSync exercises the complete batched produce path,
// including routing, per-agent buffering, encoding, and the Kafka round trip.
func BenchmarkClient_ProduceSync(b *testing.B) {
	benchmarkClientProduceSync(b, 1024, false)
}

func BenchmarkClient_ProduceSyncSmallPayload(b *testing.B) {
	benchmarkClientProduceSync(b, 16, false)
}

func BenchmarkClient_ProduceSyncSteadyState(b *testing.B) {
	benchmarkClientProduceSync(b, 1024, true)
}

func BenchmarkClient_ProduceSyncSmallPayloadSteadyState(b *testing.B) {
	benchmarkClientProduceSync(b, 16, true)
}

func benchmarkClientProduceSync(b *testing.B, valueLen int, steadyState bool) {
	const (
		topic           = "bench-topic"
		numPartitions   = int32(100)
		numBrokers      = 10
		recordsPerBatch = 100
	)

	wsc := newBenchmarkWarpstreamClient(b, topic, numPartitions, numBrokers, 0)
	if steadyState {
		seedBenchmarkAgentStats(wsc, numBrokers)
	}
	value := make([]byte, valueLen)
	records := make([]*kgo.Record, recordsPerBatch)
	for i := range records {
		records[i] = &kgo.Record{
			Topic:     topic,
			Partition: int32(i) % numPartitions,
			Value:     value,
		}
	}

	results := wsc.ProduceSync(context.Background(), records)
	for _, result := range results {
		require.NoError(b, result.Err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		results = wsc.ProduceSync(context.Background(), records)
	}
	b.StopTimer()

	for _, result := range results {
		require.NoError(b, result.Err)
	}
	b.ReportMetric(float64(b.N*recordsPerBatch)/b.Elapsed().Seconds(), "records/sec")
}

// TestWarpstreamClient_ReusedPooledRecordsAreRaceFree exercises the produce
// API's record-ownership contract under pooled-record reuse: once a record's
// promise fires (or ProduceSync returns for it), the caller may reset the record
// and return it to a pool.
//
// The bug it guards against is a data race between a still-in-flight hedge leg
// re-reading the caller's *kgo.Record and the caller resetting or reusing that
// record after its promise resolved. It only manifests when hedging is active,
// so the setup forces hedge legs to fire and linger past the primary win. The
// race detector is the reproduction signal: on the buggy code `go test -race`
// reports the hedge goroutine reading the record concurrently with the reset;
// both subtests are race-free once the client stops touching records after their
// promise resolves. CI runs `go test -race`.
func TestWarpstreamClient_ReusedPooledRecordsAreRaceFree(t *testing.T) {
	const topic = "test-topic"
	const numPartitions = 6

	// newHedgingClient builds a client whose hedge path reliably fires: a
	// 3-broker cluster with one deliberately-slow agent and an aggressive hedge
	// delay. The slow agent makes the partitions it leads hedge to a fast
	// secondary while the primary still wins, leaving a hedge leg in flight.
	//
	// The agent-stats window is seeded directly (white-box) rather than warmed
	// up: the tracker only qualifies stats once activity spans minFilledBuckets
	// across 10s buckets, so a warmup burst would qualify only when the run
	// happens to straddle a 10s wall-clock boundary. Seeding a full window of
	// healthy, low-latency stats makes shouldHedge fire deterministically from
	// the first produce; the slow agent's real 10ms latency then exceeds the
	// hedge delay, so its partitions dispatch a hedge that lingers past the win.
	newHedgingClient := func(t *testing.T, vnet *kfake.VirtualNetwork) *WarpstreamClient {
		t.Helper()

		_, addr := testkafka.CreateCluster(t, numPartitions, topic, testkafka.WithNumBrokers(3), testkafka.WithVirtualNetwork(vnet))

		c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), []Opt{
			WithAddress(addr),
			WithTopic(topic),
			WithClientID("pooled-record-race-test"),
			WithDialer(vnet.DialContext),
			WithDialTimeout(2 * time.Second),
			WithWriteTimeout(5 * time.Second),
			WithLinger(20 * time.Millisecond),
			WithBatchMaxBytes(1 << 20),
			WithHealthCheckSlowMultiplier(1.5),
			WithHealthCheckMaxSlowFraction(0.9),
			WithHealthCheckFaultyThreshold(0.5),
			WithHealthCheckMaxFaultyFraction(0.9),
			WithHedgerMinHedgeDelay(time.Millisecond),
			WithHedgerMaxHedgeAgents(3),
			WithDemoterProbeInterval(time.Second),
			WithClusterStatsTTL(50 * time.Millisecond),
			WithMetadataRefreshInterval(10 * time.Second),
			WithProduceRequestTimeout(2 * time.Second),
			WithProduceRequestTimeoutOverhead(time.Second),
		}...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		// Node 0 is slow: partitions it leads dispatch a hedge to a fast secondary
		// while the primary still wins, so a hedge leg lingers past the primary win.
		// Under the fake clock these latencies are exact, so the lingering hedge is
		// deterministic rather than a timing race.
		c.SetTestProduceResponseHook(func(ctx context.Context, nodeID int32, _ *kmsg.ProduceResponse, _ error) {
			d := time.Millisecond
			if nodeID == 0 {
				d = 10 * time.Millisecond
			}
			select {
			case <-time.After(d):
			case <-ctx.Done():
			}
		})

		// Seed a full window of healthy, low-latency stats for every agent so
		// shouldHedge is not suppressed (no cold-start, no dependence on crossing a
		// 10s bucket boundary). 1ms baseline keeps the hedge delay well below the
		// slow agent's injected 10ms latency.
		inner := c.tracker.inner.(*ObservedAgentStatsTracker).inner.(*AverageAgentStatsTracker)
		nowNs := time.Now().UnixNano()
		for _, nodeID := range c.pool.Agents() {
			seedFullWindow(inner, nodeID, nowNs, 50, 1, 0)
		}

		return c
	}

	t.Run("ProduceSync", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var vnet kfake.VirtualNetwork
			c := newHedgingClient(t, &vnet)

			pool := sync.Pool{New: func() any { return new(kgo.Record) }}
			var nextPartition atomic.Int32
			var failures atomic.Int64

			const goroutines = 16
			const perGoroutine = 40
			var wg sync.WaitGroup
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < perGoroutine; i++ {
						rec := pool.Get().(*kgo.Record)
						rec.Topic = topic
						rec.Partition = nextPartition.Add(1) % numPartitions
						rec.Value = append(rec.Value[:0], 'v')

						if res := c.ProduceSync(t.Context(), []*kgo.Record{rec}); res.FirstErr() != nil {
							failures.Add(1)
						}

						// ProduceSync has returned for rec, so the caller owns it again:
						// reset and return it to the pool. The client must not read rec
						// after this point (an in-flight hedge leg doing so is the bug).
						*rec = kgo.Record{}
						pool.Put(rec)
					}
				}()
			}
			wg.Wait()

			// The primary (partition leader) always succeeds, so every produce must
			// too; this keeps the test on the success path, where a hedge leg outlives
			// the win.
			require.Zero(t, failures.Load(), "produces must succeed")
			// Fail loudly if the setup did not actually exercise the hedge path.
			require.Positive(t, testutil.ToFloat64(c.metrics.produceRequestsHedgeTotal),
				"expected the hedge path to fire; the test would not cover the regression otherwise")
		})
	})

	t.Run("Produce", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var vnet kfake.VirtualNetwork
			c := newHedgingClient(t, &vnet)

			pool := sync.Pool{New: func() any { return new(kgo.Record) }}
			var nextPartition atomic.Int32
			var failures atomic.Int64

			const total = 800
			var wg sync.WaitGroup
			wg.Add(total)
			// Bound concurrency so the async producer doesn't buffer without limit.
			sem := make(chan struct{}, 64)
			for i := 0; i < total; i++ {
				sem <- struct{}{}
				rec := pool.Get().(*kgo.Record)
				rec.Topic = topic
				rec.Partition = nextPartition.Add(1) % numPartitions
				rec.Value = append(rec.Value[:0], 'v')

				c.Produce(t.Context(), rec, func(r *kgo.Record, err error) {
					if err != nil {
						failures.Add(1)
					}
					// The promise has fired for r, so the caller owns it again: reset
					// and return it to the pool. The client must not read r after this
					// point (an in-flight hedge leg doing so is the bug).
					*r = kgo.Record{}
					pool.Put(r)
					<-sem
					wg.Done()
				})
			}
			wg.Wait()

			require.Zero(t, failures.Load(), "produces must succeed")
			require.Positive(t, testutil.ToFloat64(c.metrics.produceRequestsHedgeTotal),
				"expected the hedge path to fire; the test would not cover the regression otherwise")
		})
	})
}

func TestWarpstreamClient_MetadataRefreshInterval(t *testing.T) {
	for _, interval := range []time.Duration{10 * time.Millisecond, 2 * time.Second, DefaultMetadataRefreshInterval, time.Hour} {
		t.Run(interval.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const topic = "test-topic"
				c, _, _, _ := newTestWarpstreamClient(t, topic, 1,
					WithMetadataRefreshInterval(interval),
					WithOnDemandMetadataRefreshInterval(min(interval, time.Second)),
					WithLinger(0))

				results := c.ProduceSync(t.Context(), []*kgo.Record{
					{Topic: topic, Partition: 0, Value: []byte("v")},
				})
				require.Len(t, results, 1)
				require.NoError(t, results[0].Err)
				assertOnDemandRefresh(t, c, 0, 0)

				time.Sleep(interval)
				synctest.Wait()
				assertOnDemandRefresh(t, c, 0, 1)
			})
		})
	}
}

func TestWarpstreamClient_OnDemandMetadataRefresh(t *testing.T) {
	const topic = "test-topic"

	t.Run("CreateTopics is visible on the next produce after a routing miss", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			vnet := &kfake.VirtualNetwork{}
			_, clusterAddr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet))
			c, err := NewWarpstreamClient(nil, reg, append(testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
			require.NoError(t, err)
			t.Cleanup(c.Close)

			assert.Equal(t, 0, testutil.CollectAndCount(reg, "warpstream_metadata_refresh_results_total"))

			const newTopic = "created-after-start"

			createReq := kmsg.NewPtrCreateTopicsRequest()
			createReq.Topics = []kmsg.CreateTopicsRequestTopic{{
				Topic:             newTopic,
				NumPartitions:     1,
				ReplicationFactor: 1,
			}}
			_, err = c.Request(t.Context(), createReq)
			require.NoError(t, err)

			// Advance the fake clock past Refresh's one-nanosecond cache-age limit.
			time.Sleep(time.Nanosecond)
			first := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: newTopic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
			})
			require.Len(t, first, 1)
			require.ErrorContains(t, first[0].Err, "no agent assigned")

			synctest.Wait()

			// New topic, same Agent NodeIDs: on_demand is unchanged, not
			// membership_changed. Constructor Refresh is not counted.
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
				string(metadataRefreshTriggerOnDemand), metadataRefreshResultUnchanged)))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
				string(metadataRefreshTriggerOnDemand), metadataRefreshResultMembershipChanged)))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
				string(metadataRefreshTriggerPeriodic), metadataRefreshResultUnchanged)))

			second := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: newTopic, Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
			})
			require.Len(t, second, 1)
			require.NoError(t, second[0].Err)
		})
	})

	t.Run("periodic refresh records periodic unchanged", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			vnet := &kfake.VirtualNetwork{}
			_, clusterAddr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet))
			c, err := NewWarpstreamClient(nil, reg, append(testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
			require.NoError(t, err)
			t.Cleanup(c.Close)

			assert.Equal(t, 0, testutil.CollectAndCount(reg, "warpstream_metadata_refresh_results_total"))

			time.Sleep(10 * time.Second)
			synctest.Wait()

			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
				string(metadataRefreshTriggerPeriodic), metadataRefreshResultUnchanged)))
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
				string(metadataRefreshTriggerOnDemand), metadataRefreshResultUnchanged)))
		})
	})

	t.Run("concurrent unknown-topic produces coalesce to one refresh", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1)

			// Advance the fake clock past Refresh's one-nanosecond cache-age limit.
			time.Sleep(time.Nanosecond)
			var meta atomic.Int64
			cluster.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
				meta.Add(1)
				return nil, nil, false
			})

			const n = 20
			start := time.Now()
			var wg sync.WaitGroup
			wg.Add(n)
			for range n {
				go func() {
					defer wg.Done()
					done := make(chan struct{})
					c.Produce(t.Context(), &kgo.Record{
						Topic: "does-not-exist", Partition: 0, Value: []byte("v"), Timestamp: time.Now(),
					}, func(*kgo.Record, error) { close(done) })
					<-done
				}()
			}
			wg.Wait()
			assert.Zero(t, time.Since(start))

			synctest.Wait()
			assert.Equal(t, int64(1), meta.Load())
		})
	})

	t.Run("Close during refresh cooldown does not deadlock", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)
			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: "does-not-exist", Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
			})
			require.Error(t, results[0].Err)
			synctest.Wait()
			c.Close()
		})
	})
}

// TestWarpstreamClient_AgentPoolChurnOnLiveRefresh drives real membership
// changes through the periodic refresh and checks the churn counters: the
// constructor refresh and an unchanged refresh add nothing, an added Agent
// counts once as added, and a removed Agent counts once as removed.
func TestWarpstreamClient_AgentPoolChurnOnLiveRefresh(t *testing.T) {
	const topic = "test-topic"

	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		vnet := &kfake.VirtualNetwork{}
		cluster, clusterAddr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet))
		c, err := NewWarpstreamClient(nil, reg, append(testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		churn := func() (added, removed float64) {
			return testutil.ToFloat64(c.metrics.agentpoolAgentsChanged[agentpoolChurnAdded]),
				testutil.ToFloat64(c.metrics.agentpoolAgentsChanged[agentpoolChurnRemoved])
		}
		refreshOnce := func() {
			time.Sleep(10 * time.Second)
			synctest.Wait()
		}

		// The constructor refresh is not churn.
		added, removed := churn()
		assert.Zero(t, added)
		assert.Zero(t, removed)

		refreshOnce()
		added, removed = churn()
		assert.Zero(t, added, "an unchanged refresh adds nothing")
		assert.Zero(t, removed)

		const newNode = int32(10)
		_, _, err = cluster.AddNode(newNode, 9092+5)
		require.NoError(t, err)
		refreshOnce()
		added, removed = churn()
		assert.Equal(t, float64(1), added)
		assert.Zero(t, removed)

		// The first refresh after RemoveNode may fail while the client still
		// holds a connection to the departed node. A failed refresh keeps the
		// previous snapshot, so it must not count as churn. Refresh until the
		// pool drops the node, then check the removal is counted exactly once.
		require.NoError(t, cluster.RemoveNode(newNode))
		for range 5 {
			if !slices.Contains(c.pool.Agents(), newNode) {
				break
			}
			refreshOnce()
			if slices.Contains(c.pool.Agents(), newNode) {
				_, removed = churn()
				assert.Zero(t, removed, "no churn while the pool still holds the node")
			}
		}
		require.NotContains(t, c.pool.Agents(), newNode)
		added, removed = churn()
		assert.Equal(t, float64(1), added)
		assert.Equal(t, float64(1), removed)

		// Further unchanged refreshes add nothing.
		refreshOnce()
		added, removed = churn()
		assert.Equal(t, float64(1), added)
		assert.Equal(t, float64(1), removed)
	})
}

func TestWarpstreamClient_IdleClusterStats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		vnet := &kfake.VirtualNetwork{}
		_, clusterAddr := testkafka.CreateCluster(t, 1, "test-topic", testkafka.WithVirtualNetwork(vnet))
		c, err := NewWarpstreamClient(nil, reg, append(testWarpstreamOpts(clusterAddr, "test-topic"), WithDialer(vnet.DialContext))...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		_, err = reg.Gather()
		require.NoError(t, err)

		require.InDelta(t, 0.0, gaugeValue(t, reg, "warpstream_cluster_stats_available"), 0)
		require.InDelta(t, 0.0, gaugeValue(t, reg, "warpstream_cluster_slow_fraction"), 0)
		require.InDelta(t, 0.0, gaugeValue(t, reg, "warpstream_cluster_slow_contributors"), 0)
		require.InDelta(t, 0.0, gaugeValue(t, reg, "warpstream_cluster_faulty_fraction"), 0)
		require.InDelta(t, 0.0, gaugeValue(t, reg, "warpstream_cluster_faulty_contributors"), 0)

		time.Sleep(10 * time.Second)
		synctest.Wait()

		require.Equal(t, float64(1), testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
			string(metadataRefreshTriggerPeriodic), metadataRefreshResultUnchanged)))
		require.InDelta(t, 0.0, gaugeValue(t, reg, "warpstream_cluster_stats_available"), 0)
	})
}

func TestWarpstreamClient_AgentAddressesGauge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		vnet := &kfake.VirtualNetwork{}
		_, clusterAddr := testkafka.CreateCluster(t, 1, "test-topic", testkafka.WithVirtualNetwork(vnet))
		c, err := NewWarpstreamClient(nil, reg, append(testWarpstreamOpts(clusterAddr, "test-topic"), WithDialer(vnet.DialContext))...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		agents := float64(len(c.pool.Agents()))
		require.Positive(t, agents)
		assert.Equal(t, agents, testutil.ToFloat64(c.metrics.agentPoolAgentsUnique))
		assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.agentPoolAgentsShared))
	})
}

func TestWarpstreamClient_NoteLeaderDrops(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := &WarpstreamClient{
		logger:       nopLogger{},
		metrics:      newMetrics(reg),
		refreshNowCh: make(chan struct{}, 1),
	}

	c.noteLeaderDrops(leaderDrops{}, true)
	assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.agentPoolExcludedLeaders))
	select {
	case <-c.refreshNowCh:
		t.Fatal("clean refresh nudged")
	default:
	}

	c.noteLeaderDrops(leaderDrops{Count: 2, Topic: "ingest", Partition: 35, NodeID: 99}, true)
	assert.Equal(t, float64(2), testutil.ToFloat64(c.metrics.agentPoolExcludedLeaders))
	select {
	case <-c.refreshNowCh:
	default:
		t.Fatal("refresh that excluded leaders did not nudge")
	}

	// Constructor path publishes the count and does not fill the nudge channel.
	// The gauge holds the latest count; it does not accumulate across refreshes.
	c.noteLeaderDrops(leaderDrops{Count: 1, Topic: "ingest", Partition: 0, NodeID: 7}, false)
	assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.agentPoolExcludedLeaders))
	select {
	case <-c.refreshNowCh:
		t.Fatal("constructor refresh nudged")
	default:
	}

	// A clean refresh clears the gauge and does not nudge.
	c.noteLeaderDrops(leaderDrops{}, true)
	assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.agentPoolExcludedLeaders))
	select {
	case <-c.refreshNowCh:
		t.Fatal("clean refresh nudged")
	default:
	}
}

type recordingLogger struct {
	mu    sync.Mutex
	lines []loggedLine
}

type loggedLine struct {
	msg     string
	keyvals []any
}

func (l *recordingLogger) Level() kgo.LogLevel { return kgo.LogLevelWarn }

func (l *recordingLogger) Log(_ kgo.LogLevel, msg string, keyvals ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, loggedLine{msg: msg, keyvals: keyvals})
}

func (l *recordingLogger) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.lines)
}

func (l *recordingLogger) countMsg(msg string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, line := range l.lines {
		if line.msg == msg {
			n++
		}
	}
	return n
}

func (l *recordingLogger) last() loggedLine {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lines[len(l.lines)-1]
}

func TestWarpstreamClient_NoteAgentAddresses(t *testing.T) {
	lb := brokerAddress{host: "agents.svc.cluster.local.", port: 9092}
	shared := func(agents, sharedAgents int) addressStats {
		s := addressStats{agents: agents, shared: sharedAgents, addresses: agents - sharedAgents + 1}
		if sharedAgents > 0 {
			s.top, s.topAgents = lb, sharedAgents
		}
		return s
	}

	newClient := func(cur addressStats) (*WarpstreamClient, *recordingLogger) {
		logger := &recordingLogger{}
		pool := &AgentPool{}
		pool.state.Store(&poolState{addresses: cur})
		return &WarpstreamClient{
			logger:  logger,
			metrics: newMetrics(prometheus.NewRegistry()),
			pool:    pool,
		}, logger
	}
	split := func(t *testing.T, c *WarpstreamClient) (unique, shared float64) {
		t.Helper()
		return testutil.ToFloat64(c.metrics.agentPoolAgentsUnique), testutil.ToFloat64(c.metrics.agentPoolAgentsShared)
	}

	t.Run("nothing shared never logs and publishes the split", func(t *testing.T) {
		c, logger := newClient(addressStats{agents: 5, addresses: 5})
		c.noteAgentAddresses(addressStats{}, true)
		assert.Zero(t, logger.count())
		unique, sharedAgents := split(t, c)
		assert.Equal(t, float64(5), unique)
		assert.Equal(t, float64(0), sharedAgents)
	})

	t.Run("constructor logs a shared start", func(t *testing.T) {
		c, logger := newClient(shared(10, 10))
		c.noteAgentAddresses(addressStats{}, false)
		require.Equal(t, 1, logger.count())
		line := logger.last()
		assert.Equal(t, "warpstream agentpool: agents share an address", line.msg)
		assert.Equal(t, []any{
			"agents", 10,
			"agents_sharing_address", 10,
			"distinct_addresses", 1,
			"top_shared_address", "agents.svc.cluster.local.:9092",
			"top_shared_address_agents", 10,
		}, line.keyvals)
		unique, sharedAgents := split(t, c)
		assert.Equal(t, float64(0), unique)
		assert.Equal(t, float64(10), sharedAgents)
	})

	t.Run("unchanged refresh with the same shared count does not log", func(t *testing.T) {
		c, logger := newClient(shared(10, 10))
		c.noteAgentAddresses(shared(10, 10), false)
		assert.Zero(t, logger.count())
		_, sharedAgents := split(t, c)
		assert.Equal(t, float64(10), sharedAgents)
	})

	t.Run("membership change logs even when the shared count is the same", func(t *testing.T) {
		c, logger := newClient(shared(10, 10))
		c.noteAgentAddresses(shared(10, 10), true)
		assert.Equal(t, 1, logger.count())
	})

	t.Run("same shared count but the shared address moved logs", func(t *testing.T) {
		moved := shared(10, 2)
		moved.top = brokerAddress{host: "other.svc.cluster.local.", port: 9092}
		c, logger := newClient(moved)
		c.noteAgentAddresses(shared(10, 2), false)
		assert.Equal(t, 1, logger.count())
	})

	t.Run("same NodeIDs but the shared count moved logs", func(t *testing.T) {
		c, logger := newClient(shared(10, 2))
		c.noteAgentAddresses(addressStats{agents: 10, addresses: 10}, false)
		assert.Equal(t, 1, logger.count())
	})

	t.Run("sharing that clears does not log and zeroes the gauge", func(t *testing.T) {
		c, logger := newClient(addressStats{agents: 10, addresses: 10})
		c.noteAgentAddresses(shared(10, 10), true)
		assert.Zero(t, logger.count())
		unique, sharedAgents := split(t, c)
		assert.Equal(t, float64(10), unique)
		assert.Equal(t, float64(0), sharedAgents)
	})

	t.Run("a flap logs each time sharing appears", func(t *testing.T) {
		c, logger := newClient(shared(10, 2))
		c.noteAgentAddresses(addressStats{agents: 10, addresses: 10}, false)
		c.pool.state.Store(&poolState{addresses: addressStats{agents: 10, addresses: 10}})
		c.noteAgentAddresses(shared(10, 2), false)
		c.pool.state.Store(&poolState{addresses: shared(10, 2)})
		c.noteAgentAddresses(addressStats{agents: 10, addresses: 10}, false)
		assert.Equal(t, 2, logger.count())
	})
}

// TestWarpstreamClient_SharedAddressesThroughRefresh serves Metadata that
// advertises the same Host and Port for several NodeIDs and drives the
// constructor and refreshPool, so the real refresh wiring decides what is
// logged and published.
func TestWarpstreamClient_SharedAddressesThroughRefresh(t *testing.T) {
	const (
		topic  = "test-topic"
		logMsg = "warpstream agentpool: agents share an address"
	)

	synctest.Test(t, func(t *testing.T) {
		vnet := &kfake.VirtualNetwork{}
		cluster, clusterAddr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet), testkafka.WithNumBrokers(3))

		var real []brokerAddress
		for _, addr := range cluster.ListenAddrs() {
			host, portStr, err := net.SplitHostPort(addr)
			require.NoError(t, err)
			port, err := strconv.Atoi(portStr)
			require.NoError(t, err)
			real = append(real, brokerAddress{host: host, port: int32(port)})
		}
		require.Len(t, real, 3)
		a, b, d := real[0], real[1], real[2]

		type advertised struct {
			node int32
			addr brokerAddress
		}
		var (
			current atomic.Pointer[[]advertised]
			failing atomic.Bool
		)
		serve := func(brokers ...advertised) { current.Store(&brokers) }
		serve(advertised{0, a}, advertised{1, a})

		topicID := [16]byte{1}
		cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			resp := req.ResponseKind().(*kmsg.MetadataResponse)
			resp.Version = req.GetVersion()
			if failing.Load() {
				// A response error fails this one fetch. Closing the connection
				// instead makes kgo retry, so the step would not be one failure.
				resp.ErrorCode = kerr.UnknownServerError.Code
				return resp, nil, true
			}
			for _, br := range *current.Load() {
				resp.Brokers = append(resp.Brokers, kmsg.MetadataResponseBroker{NodeID: br.node, Host: br.addr.host, Port: br.addr.port})
			}
			name := topic
			resp.Topics = []kmsg.MetadataResponseTopic{{
				Topic:   &name,
				TopicID: topicID,
				Partitions: []kmsg.MetadataResponseTopicPartition{{
					Partition: 0, Leader: 0, Replicas: []int32{0}, ISR: []int32{0},
				}},
			}}
			return resp, nil, true
		})

		logger := &recordingLogger{}
		reg := prometheus.NewPedanticRegistry()
		// The ticker and kgo's metadata loop share this interval and fire together
		// in fake time, so kgo closes the connection under the refresh. An hour
		// keeps both blocked; each step calls refreshPool, the function the ticker runs.
		c, err := NewWarpstreamClient(logger, reg, append(testWarpstreamOpts(clusterAddr, topic),
			WithDialer(vnet.DialContext),
			WithMetadataRefreshInterval(time.Hour),
		)...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		split := func() (unique, shared float64) {
			return testutil.ToFloat64(c.metrics.agentPoolAgentsUnique), testutil.ToFloat64(c.metrics.agentPoolAgentsShared)
		}
		failedRefreshes := func() float64 {
			return testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
				string(metadataRefreshTriggerPeriodic), metadataRefreshResultFailed))
		}
		refreshOnce := func() {
			before := failedRefreshes()
			// RequestCachedMetadata serves a cache younger than a nanosecond.
			// Production refreshes are seconds apart, so this is the same path.
			time.Sleep(time.Nanosecond)
			c.refreshPool(metadataRefreshTriggerPeriodic)
			if failing.Load() {
				return
			}
			require.Equal(t, before, failedRefreshes())
		}
		lastField := func(key string) any {
			kv := logger.last().keyvals
			for i := 0; i+1 < len(kv); i += 2 {
				if kv[i] == key {
					return kv[i+1]
				}
			}
			t.Fatalf("log field %q not found", key)
			return nil
		}

		// The constructor sees two NodeIDs on one address and logs at startup.
		assert.Equal(t, 1, logger.countMsg(logMsg))
		unique, shared := split()
		assert.Equal(t, float64(0), unique)
		assert.Equal(t, float64(2), shared)
		assert.Equal(t, 2, lastField("agents_sharing_address"))
		assert.Equal(t, a.String(), lastField("top_shared_address"))

		// An unchanged refresh stays quiet while the pool is still shared.
		refreshOnce()
		assert.Equal(t, 1, logger.countMsg(logMsg))

		// A third NodeID joining the shared address is a membership change.
		serve(advertised{0, a}, advertised{1, a}, advertised{2, a})
		refreshOnce()
		assert.Equal(t, 2, logger.countMsg(logMsg))
		assert.Equal(t, 3, lastField("agents_sharing_address"))

		// Same NodeIDs, one moved to another address: no membership change, but
		// the shared count dropped from 3 to 2, so it logs.
		serve(advertised{0, a}, advertised{1, b}, advertised{2, a})
		refreshOnce()
		assert.Equal(t, 3, logger.countMsg(logMsg))
		assert.Equal(t, 2, lastField("agents_sharing_address"))

		// A failed refresh keeps the previous gauge values and logs nothing.
		failedBefore := failedRefreshes()
		failing.Store(true)
		refreshOnce()
		// The refresh has finished and failed, so the gauges below are the kept values.
		require.Equal(t, failedBefore+1, failedRefreshes())
		failing.Store(false)
		unique, shared = split()
		assert.Equal(t, float64(1), unique)
		assert.Equal(t, float64(2), shared)
		assert.Equal(t, 3, logger.countMsg(logMsg))

		// The shared pair moves together to another address: same NodeIDs and
		// the same shared count, but the logged address would be stale.
		serve(advertised{0, d}, advertised{1, b}, advertised{2, d})
		refreshOnce()
		assert.Equal(t, 4, logger.countMsg(logMsg))
		assert.Equal(t, d.String(), lastField("top_shared_address"))

		// Everyone gets their own address: the gauge clears and nothing logs.
		serve(advertised{0, a}, advertised{1, b}, advertised{2, d})
		refreshOnce()
		unique, shared = split()
		assert.Equal(t, float64(3), unique)
		assert.Equal(t, float64(0), shared)
		assert.Equal(t, 4, logger.countMsg(logMsg))
	})
}

func TestWarpstreamClient_WaitRefreshCooldown(t *testing.T) {
	t.Run("fetch time counts toward the interval", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := &WarpstreamClient{
				cfg:        Config{OnDemandMetadataRefreshInterval: time.Second},
				refreshCtx: ctx,
			}

			startedAt := time.Now()
			c.waitRefreshCooldown(time.Second, 250*time.Millisecond)
			assert.Equal(t, 750*time.Millisecond, time.Since(startedAt))
		})
	})

	t.Run("no additional wait after a slow fetch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := &WarpstreamClient{
				cfg:        Config{OnDemandMetadataRefreshInterval: time.Second},
				refreshCtx: ctx,
			}

			startedAt := time.Now()
			c.waitRefreshCooldown(time.Second, 2*time.Second)
			assert.Zero(t, time.Since(startedAt))
		})
	})

	t.Run("close interrupts the wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			c := &WarpstreamClient{
				cfg:        Config{OnDemandMetadataRefreshInterval: time.Second},
				refreshCtx: ctx,
			}

			startedAt := time.Now()
			go func() {
				time.Sleep(100 * time.Millisecond)
				cancel()
			}()
			c.waitRefreshCooldown(time.Second, 0)
			assert.Equal(t, 100*time.Millisecond, time.Since(startedAt))
		})
	})
}

func TestRefreshBackoff_Advance(t *testing.T) {
	b := newRefreshBackoff(time.Second, 10*time.Second)
	assert.Equal(t, time.Second, b.current())
	for _, want := range []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second, 10 * time.Second} {
		b.advance()
		assert.Equal(t, want, b.current())
	}
	b.reset()
	assert.Equal(t, time.Second, b.current())

	// Doubling this delay would wrap time.Duration. advance saturates instead.
	ceiling := time.Duration(math.MaxInt64)
	b = newRefreshBackoff(ceiling/2+1, ceiling)
	b.advance()
	assert.Equal(t, ceiling, b.current())
}

func TestWarpstreamClient_OnDemandRefreshBackoff(t *testing.T) {
	const topic = "test-topic"

	t.Run("leader drop backs off until a clean snapshot restores the leader", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := &kfake.VirtualNetwork{}
			cluster, clusterAddr := testkafka.CreateCluster(t, 1, topic,
				testkafka.WithVirtualNetwork(vnet), testkafka.WithNumBrokers(3))
			c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), append(
				testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
			require.NoError(t, err)
			t.Cleanup(c.Close)

			before := c.demoter.Candidates(topic, 0, 1)
			require.Len(t, before, 1)
			leader := before[0].NodeID

			raw, err := c.Request(t.Context(), kmsg.NewPtrMetadataRequest())
			require.NoError(t, err)
			template := raw.(*kmsg.MetadataResponse)

			var poison atomic.Bool
			cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				if !poison.Load() {
					return nil, nil, false
				}
				return metadataWithMissingLeaders(template, 99, req.GetVersion()), nil, true
			})

			poison.Store(true)
			time.Sleep(time.Nanosecond)
			c.triggerRefresh()
			synctest.Wait()
			assertOnDemandRefresh(t, c, 1, 0)
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.agentPoolExcludedLeaders))
			assertMissingLeader(t, c, topic)

			results := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("stand-in"), Timestamp: time.Now()},
			})
			require.Len(t, results, 1)
			require.NoError(t, results[0].Err)

			// Gaps after the first fetch: 1s, 2s, 4s, 8s, then 10s. The 10s
			// gap ends as the periodic tick lands; the queued nudge keeps it
			// on-demand, so the delay does not fall back to 1s.
			for i, gap := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second} {
				time.Sleep(gap)
				synctest.Wait()
				assertOnDemandRefresh(t, c, float64(i+2), 0)
			}
			// Six refreshes later the gauge still reads one excluded leader: it is
			// state, not a running total, so the backoff does not move it.
			assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.agentPoolExcludedLeaders))

			time.Sleep(time.Second)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 6, 0)

			poison.Store(false)
			time.Sleep(9 * time.Second)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 7, 0)
			// The clean fetch clears the gauge.
			assert.Equal(t, float64(0), testutil.ToFloat64(c.metrics.agentPoolExcludedLeaders))
			assertLeaderRestored(t, c, topic, leader)

			restored := c.ProduceSync(t.Context(), []*kgo.Record{
				{Topic: topic, Partition: 0, Value: []byte("leader"), Timestamp: time.Now()},
			})
			require.Len(t, restored, 1)
			require.NoError(t, restored[0].Err)

			// The clean fetch did not ask for another. The periodic tick
			// resets the gap to the floor.
			time.Sleep(9 * time.Second)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 7, 0)
			time.Sleep(time.Second)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 7, 1)

			c.triggerRefresh()
			synctest.Wait()
			assertOnDemandRefresh(t, c, 8, 1)
			// Queue the next nudge during the floor cooldown. A delay still
			// at the ceiling would not fetch again inside this second.
			c.triggerRefresh()
			time.Sleep(500 * time.Millisecond)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 8, 1)
			time.Sleep(500 * time.Millisecond)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 9, 1)
		})
	})

	t.Run("routing miss uses the same backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, _, _, _ := newTestWarpstreamClient(t, topic, 1)

			time.Sleep(time.Nanosecond)
			miss := func() {
				results := c.ProduceSync(t.Context(), []*kgo.Record{
					{Topic: "does-not-exist", Partition: 0, Value: []byte("v"), Timestamp: time.Now()},
				})
				require.ErrorContains(t, results[0].Err, "no agent assigned")
			}

			miss()
			synctest.Wait()
			assertOnDemandRefresh(t, c, 1, 0)

			miss()
			time.Sleep(500 * time.Millisecond)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 1, 0)
			time.Sleep(500 * time.Millisecond)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 2, 0)

			miss()
			time.Sleep(time.Second)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 2, 0)
			time.Sleep(time.Second)
			synctest.Wait()
			assertOnDemandRefresh(t, c, 3, 0)
		})
	})

	t.Run("failed fetch advances backoff and close interrupts the cooldown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1)
			raw, err := c.Request(t.Context(), kmsg.NewPtrMetadataRequest())
			require.NoError(t, err)
			template := raw.(*kmsg.MetadataResponse)
			// A response error fails the fetch in one round trip. Closing the
			// connection instead makes kgo retry, and that retry time would
			// swallow the cooldown this test is measuring.
			cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				resp := cloneMetadataResponse(template, req.GetVersion())
				resp.ErrorCode = kerr.UnknownServerError.Code
				return resp, nil, true
			})

			time.Sleep(time.Nanosecond)
			c.triggerRefresh()
			synctest.Wait()
			assert.Equal(t, float64(1), failedOnDemandRefreshes(c))

			c.triggerRefresh()
			time.Sleep(500 * time.Millisecond)
			synctest.Wait()
			assert.Equal(t, float64(1), failedOnDemandRefreshes(c))
			time.Sleep(500 * time.Millisecond)
			synctest.Wait()
			assert.Equal(t, float64(2), failedOnDemandRefreshes(c))

			c.triggerRefresh()
			time.Sleep(time.Second)
			synctest.Wait()
			assert.Equal(t, float64(2), failedOnDemandRefreshes(c))
			time.Sleep(time.Second)
			synctest.Wait()
			assert.Equal(t, float64(3), failedOnDemandRefreshes(c))

			startedAt := time.Now()
			c.Close()
			assert.Zero(t, time.Since(startedAt))
		})
	})

	t.Run("close during a leader-drop cooldown does not fetch again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := &kfake.VirtualNetwork{}
			cluster, clusterAddr := testkafka.CreateCluster(t, 1, topic,
				testkafka.WithVirtualNetwork(vnet), testkafka.WithNumBrokers(3))
			c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), append(
				testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
			require.NoError(t, err)
			t.Cleanup(c.Close)

			raw, err := c.Request(t.Context(), kmsg.NewPtrMetadataRequest())
			require.NoError(t, err)
			template := raw.(*kmsg.MetadataResponse)

			var poison atomic.Bool
			cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				if !poison.Load() {
					return nil, nil, false
				}
				return metadataWithMissingLeaders(template, 99, req.GetVersion()), nil, true
			})

			poison.Store(true)
			time.Sleep(time.Nanosecond)
			c.triggerRefresh()
			synctest.Wait()
			assertOnDemandRefresh(t, c, 1, 0)

			// noteLeaderDrops already queued the next nudge. Close must not run it.
			startedAt := time.Now()
			c.Close()
			assert.Zero(t, time.Since(startedAt))
			assertOnDemandRefresh(t, c, 1, 0)
		})
	})

	t.Run("close during a periodic fetch does not run a queued nudge", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Forty passes. One pass still succeeds about half the time if the
			// refreshCtx.Err() return after a periodic fetch is removed.
			for i := range 40 {
				c, cluster, _, _ := newTestWarpstreamClient(t, topic, 1)
				release := make(chan struct{})
				var blockNext atomic.Bool
				blockNext.Store(true)
				cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
					cluster.KeepControl()
					// AgentPool.Refresh asks for every topic. kgo's own loop asks
					// for brokers only, and blocking that request stalls the cluster.
					if req.(*kmsg.MetadataRequest).Topics == nil && blockNext.CompareAndSwap(true, false) {
						cluster.SleepControl(func() { <-release })
					}
					return nil, nil, false
				})

				time.Sleep(10 * time.Second)
				synctest.Wait()
				// Queue a nudge while a Metadata request may be in flight. The count
				// below is taken after that nudge has either run or is still waiting
				// behind the blocked request.
				c.triggerRefresh()
				synctest.Wait()
				before := onDemandRefreshes(c)

				go c.Close()
				synctest.Wait()
				close(release)
				synctest.Wait()

				assert.Equal(t, before, onDemandRefreshes(c), "iteration %d", i)
			}
		})
	})
}

// TestWarpstreamClient_ExcludedLeadersGaugeAcrossRefreshes checks the gauge
// follows the latest successful snapshot: set while a leader is excluded,
// unchanged by a failed refresh, and back to zero once a clean refresh lands.
func TestWarpstreamClient_ExcludedLeadersGaugeAcrossRefreshes(t *testing.T) {
	const topic = "test-topic"

	synctest.Test(t, func(t *testing.T) {
		vnet := &kfake.VirtualNetwork{}
		cluster, clusterAddr := testkafka.CreateCluster(t, 1, topic,
			testkafka.WithVirtualNetwork(vnet), testkafka.WithNumBrokers(3))
		c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), append(
			testWarpstreamOpts(clusterAddr, topic), WithDialer(vnet.DialContext))...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		gauge := func() float64 { return testutil.ToFloat64(c.metrics.agentPoolExcludedLeaders) }
		// The constructor refresh saw a healthy cluster.
		assert.Zero(t, gauge())

		raw, err := c.Request(t.Context(), kmsg.NewPtrMetadataRequest())
		require.NoError(t, err)
		template := raw.(*kmsg.MetadataResponse)

		var poison, fail atomic.Bool
		cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			switch {
			case fail.Load():
				// A response error fails the fetch in one round trip.
				resp := cloneMetadataResponse(template, req.GetVersion())
				resp.ErrorCode = kerr.UnknownServerError.Code
				return resp, nil, true
			case poison.Load():
				return metadataWithMissingLeaders(template, 99, req.GetVersion()), nil, true
			}
			return nil, nil, false
		})

		// A refresh that excludes a leader publishes it.
		poison.Store(true)
		time.Sleep(time.Nanosecond)
		c.triggerRefresh()
		synctest.Wait()
		assert.Equal(t, float64(1), gauge())
		assertMissingLeader(t, c, topic)

		// A failed refresh keeps the previous snapshot and the previous value.
		fail.Store(true)
		c.triggerRefresh()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		assert.GreaterOrEqual(t, failedOnDemandRefreshes(c), float64(1))
		assert.Equal(t, float64(1), gauge(), "a failed refresh must not move the gauge")
		assertMissingLeader(t, c, topic)

		// A clean refresh clears it.
		fail.Store(false)
		poison.Store(false)
		c.triggerRefresh()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		assert.Zero(t, gauge())
	})
}

func assertOnDemandRefresh(t *testing.T, c *WarpstreamClient, onDemand, periodic float64) {
	t.Helper()
	assert.Equal(t, onDemand, testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
		string(metadataRefreshTriggerOnDemand), metadataRefreshResultUnchanged)))
	assert.Equal(t, periodic, testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
		string(metadataRefreshTriggerPeriodic), metadataRefreshResultUnchanged)))
}

func onDemandRefreshes(c *WarpstreamClient) float64 {
	return testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
		string(metadataRefreshTriggerOnDemand), metadataRefreshResultUnchanged)) +
		failedOnDemandRefreshes(c)
}

func failedOnDemandRefreshes(c *WarpstreamClient) float64 {
	return testutil.ToFloat64(c.metrics.metadataRefreshResultsTotal.WithLabelValues(
		string(metadataRefreshTriggerOnDemand), metadataRefreshResultFailed))
}

func assertMissingLeader(t *testing.T, c *WarpstreamClient, topic string) {
	t.Helper()
	_, ok := c.pool.Strategy().(*DefaultPartitionAssignmentStrategy).leaders[topicPartition{topic: topic, partition: 0}]
	assert.False(t, ok)
	cands := c.demoter.Candidates(topic, 0, 1)
	require.Len(t, cands, 1)
	assert.NotEqual(t, int32(99), cands[0].NodeID)
	assert.Contains(t, c.pool.Agents(), cands[0].NodeID)
}

func assertLeaderRestored(t *testing.T, c *WarpstreamClient, topic string, leader int32) {
	t.Helper()
	got, ok := c.pool.Strategy().(*DefaultPartitionAssignmentStrategy).leaders[topicPartition{topic: topic, partition: 0}]
	require.True(t, ok)
	assert.Equal(t, leader, got)
	cands := c.demoter.Candidates(topic, 0, 1)
	require.Len(t, cands, 1)
	assert.Equal(t, leader, cands[0].NodeID)
}

func cloneMetadataResponse(src *kmsg.MetadataResponse, version int16) *kmsg.MetadataResponse {
	out := *src
	out.Version = version
	out.Brokers = slices.Clone(src.Brokers)
	out.Topics = slices.Clone(src.Topics)
	for i := range out.Topics {
		out.Topics[i].Partitions = slices.Clone(src.Topics[i].Partitions)
	}
	return &out
}

func metadataWithMissingLeaders(src *kmsg.MetadataResponse, missingLeader int32, version int16) *kmsg.MetadataResponse {
	out := cloneMetadataResponse(src, version)
	for i := range out.Topics {
		for j := range out.Topics[i].Partitions {
			out.Topics[i].Partitions[j].Leader = missingLeader
		}
	}
	return out
}

// lockedBuffer is a concurrency-safe sink for logger output, which franz-go
// writes from its background broker goroutines concurrently with the test.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestWarpstreamClient_RoutingMetricsReconcile(t *testing.T) {
	const topic = "test-topic"
	synctest.Test(t, func(t *testing.T) {
		c, _, _, _ := newTestWarpstreamClient(t, topic, 4)
		// The single fake broker is node 0. Partition 0 names it as leader,
		// partition 1 has no entry (stand-in), partition 2 is unnamed and
		// partitions past 3 do not exist.
		live := c.pool.state.Load()
		c.pool.state.Store(&poolState{
			agents:   live.agents,
			topicIDs: live.topicIDs,
			strategy: newDefaultPartitionAssignmentStrategy([]int32{0},
				map[topicPartition]int32{{topic: topic, partition: 0}: 0},
				nil,
				map[topicPartition]struct{}{{topic: topic, partition: 2}: {}},
				map[string]int32{topic: 4}),
		})

		rec := func(topic string, partition int32, size int) *kgo.Record {
			return &kgo.Record{Topic: topic, Partition: partition, Value: make([]byte, size), Timestamp: time.Now()}
		}
		results := c.ProduceSync(t.Context(), []*kgo.Record{
			rec(topic, 0, 1), rec(topic, 0, 1),
			rec(topic, 1, 1), rec(topic, 1, 1), rec(topic, 1, 1),
			rec(topic, 2, 1),
			rec(topic, 9, 1), rec(topic, 9, 1),
			rec("other", 0, 1),
			rec(topic, 0, 2<<20), // larger than the test client's 1<<20 BatchMaxBytes
		})
		require.Len(t, results, 10)
		for _, i := range []int{0, 1, 2, 3, 4} {
			assert.NoError(t, results[i].Err)
		}

		var (
			routes = testutil.ToFloat64(c.metrics.partitionRoutes[routeSourceLeader]) + testutil.ToFloat64(c.metrics.partitionRoutes[routeSourceStandIn])
			misses float64
		)
		for _, m := range c.metrics.routingMisses {
			misses += testutil.ToFloat64(m)
		}
		tooLarge := testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedRecordTooLarge))
		noAgent := testutil.ToFloat64(c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned))

		assert.Equal(t, float64(2), testutil.ToFloat64(c.metrics.partitionRoutes[routeSourceLeader]))
		assert.Equal(t, float64(3), testutil.ToFloat64(c.metrics.partitionRoutes[routeSourceStandIn]))
		assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.routingMisses[routingMissNoLeader]))
		assert.Equal(t, float64(2), testutil.ToFloat64(c.metrics.routingMisses[routingMissPartitionOutOfRange]))
		assert.Equal(t, float64(1), testutil.ToFloat64(c.metrics.routingMisses[routingMissUnknownTopic]))
		// Every submitted record is exactly one of: too large, routed, or a miss.
		assert.Equal(t, testutil.ToFloat64(c.metrics.produceRecordsTotal), tooLarge+routes+misses)
		assert.Equal(t, noAgent, misses)

		// Produce counts one record per call. The rejected batch above nudged a
		// refresh that may have replaced the injected strategy, so only the
		// total is stable here.
		var promised sync.WaitGroup
		promised.Add(2)
		c.Produce(t.Context(), rec(topic, 1, 1), func(*kgo.Record, error) { promised.Done() })
		c.Produce(t.Context(), rec(topic, 9, 1), func(*kgo.Record, error) { promised.Done() })
		promised.Wait()
		assert.Equal(t, float64(6), testutil.ToFloat64(c.metrics.partitionRoutes[routeSourceLeader])+testutil.ToFloat64(c.metrics.partitionRoutes[routeSourceStandIn]))
		assert.Equal(t, float64(3), testutil.ToFloat64(c.metrics.routingMisses[routingMissPartitionOutOfRange]))
	})
}

func TestWarpstreamClient_BufferMaxBytesGauge(t *testing.T) {
	gaugeValue := func(t *testing.T, reg *prometheus.Registry) float64 {
		t.Helper()
		families, err := reg.Gather()
		require.NoError(t, err)
		for _, f := range families {
			if f.GetName() == "warpstream_produce_buffer_max_bytes" {
				require.Len(t, f.GetMetric(), 1)
				assert.Empty(t, f.GetMetric()[0].GetLabel())
				return f.GetMetric()[0].GetGauge().GetValue()
			}
		}
		require.Fail(t, "warpstream_produce_buffer_max_bytes not exported")
		return 0
	}

	for _, budget := range []int32{DefaultBatchMaxBytes, 123_456} {
		t.Run("", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := &kfake.VirtualNetwork{}
				_, addr := testkafka.CreateCluster(t, 2, "budget", testkafka.WithNumBrokers(2), testkafka.WithVirtualNetwork(vnet))
				// Separate registries per client avoid registration collisions.
				reg := prometheus.NewPedanticRegistry()
				opts := append(testWarpstreamOpts(addr, "budget"), WithDialer(vnet.DialContext), WithBatchMaxBytes(budget))
				c, err := NewWarpstreamClient(nil, reg, opts...)
				require.NoError(t, err)
				t.Cleanup(c.Close)

				assert.Equal(t, float64(budget), gaugeValue(t, reg))
				// The gauge keeps reporting the configured value with no flushes.
				assert.Equal(t, float64(budget), gaugeValue(t, reg))
			})
		})
	}
}

func TestWarpstreamClient_ProduceCountsPrimaryBufferFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := &kfake.VirtualNetwork{}
		_, addr := testkafka.CreateCluster(t, 2, "flush-metrics", testkafka.WithNumBrokers(2), testkafka.WithVirtualNetwork(vnet))
		opts := append(testWarpstreamOpts(addr, "flush-metrics"), WithDialer(vnet.DialContext))
		c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), opts...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		record := &kgo.Record{Topic: "flush-metrics", Partition: 0, Value: make([]byte, 100), Timestamp: time.UnixMilli(1000)}
		want := float64(singleRecordBatchEstimateBytes(record))
		require.NoError(t, c.ProduceSync(context.Background(), []*kgo.Record{record}).FirstErr())
		synctest.Wait()

		// One record, flushed by the 10ms linger of testWarpstreamOpts.
		assertBufferFlushes(t, c.metrics, primaryFlushes(map[flushReason]flushObservation{flushReasonTimeBudgetExceeded: {1, want, 1}}))
	})
}
