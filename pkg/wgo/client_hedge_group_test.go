package wgo

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/grafana/warpstream-go/pkg/internal/testkafka"
)

// Records produced one call at a time coalesce into one primary flush; when that
// flush fails, they reach the fallback agent as one hedge group. A group from
// another primary is already pending there and the two do not fit one request,
// so the buffer must flush the earlier group first instead of splitting the new one.
func TestWarpstreamClient_ProduceHedgeGroupStaysInOneRequest(t *testing.T) {
	const (
		topic         = "hedge-group"
		numPartitions = 12
		valueSize     = 150
	)
	synctest.Test(t, func(t *testing.T) {
		vnet := &kfake.VirtualNetwork{}
		cluster, addr := testkafka.CreateCluster(t, numPartitions, topic, testkafka.WithNumBrokers(3), testkafka.WithVirtualNetwork(vnet))
		record := func(partition int32, value string) *kgo.Record {
			v := make([]byte, valueSize)
			copy(v, value)
			return &kgo.Record{Topic: topic, Partition: partition, Value: v, Timestamp: time.UnixMilli(1000)}
		}
		est := singleRecordBatchEstimateBytes(record(0, "x"))
		opts := append(testWarpstreamOpts(addr, topic),
			WithDialer(vnet.DialContext),
			// One record's group fits; the foreign record plus the two-record group does not.
			WithBatchMaxBytes(int32(5*est/2)),
			WithHedgerMaxHedgeAgents(2),
			WithHedgerMinHedgeDelay(time.Hour),
		)
		c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), opts...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		// partitions a and b share a primary and a fallback; foreign has another
		// primary but the same fallback.
		var a, b, foreign, primary, fallback int32 = -1, -1, -1, -1, -1
	search:
		for x := range int32(numPartitions) {
			cx := c.demoter.Candidates(topic, x, 2)
			for y := x + 1; y < numPartitions; y++ {
				cy := c.demoter.Candidates(topic, y, 2)
				if len(cx) != 2 || len(cy) != 2 || cx[0].NodeID != cy[0].NodeID || cx[1].NodeID != cy[1].NodeID {
					continue
				}
				for z := range int32(numPartitions) {
					cz := c.demoter.Candidates(topic, z, 2)
					if len(cz) == 2 && cz[0].NodeID != cx[0].NodeID && cz[1].NodeID == cx[1].NodeID && cz[0].NodeID != cx[1].NodeID {
						a, b, foreign, primary, fallback = x, y, z, cx[0].NodeID, cx[1].NodeID
						break search
					}
				}
			}
		}
		// -1 means the search found no partitions with the required layout: two sharing
		// a primary and fallback, plus one with another primary and the same fallback.
		require.NotEqual(t, int32(-1), a)

		var (
			mu               sync.Mutex
			fallbackRequests [][]int32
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
					if node == fallback {
						code = kerrNoError
					}
					out.Partitions = append(out.Partitions, kmsg.ProduceResponseTopicPartition{Partition: rp.Partition, ErrorCode: code})
				}
				presp.Topics = append(presp.Topics, out)
			}
			if node == fallback {
				slices.Sort(partitions)
				mu.Lock()
				fallbackRequests = append(fallbackRequests, partitions)
				mu.Unlock()
			}
			return presp, nil, true
		})
		// The foreign primary fails first so its hedge group is pending on the
		// fallback when the later group arrives.
		c.SetTestProduceResponseHook(func(_ context.Context, nodeID int32, _ *kmsg.ProduceResponse, _ error) {
			if nodeID == primary {
				time.Sleep(time.Millisecond)
			}
		})

		results := make(chan error, 3)
		cb := func(_ *kgo.Record, err error) { results <- err }
		c.Produce(t.Context(), record(foreign, "foreign"), cb)
		c.Produce(t.Context(), record(a, "a"), cb)
		c.Produce(t.Context(), record(b, "b"), cb)
		for range 3 {
			assert.NoError(t, <-results)
		}

		mu.Lock()
		defer mu.Unlock()
		inOneRequest := slices.ContainsFunc(fallbackRequests, func(p []int32) bool {
			return slices.Contains(p, a) && slices.Contains(p, b)
		})
		assert.True(t, inOneRequest, "the group's partitions must share one fallback request, got %v", fallbackRequests)
		for _, p := range fallbackRequests {
			assert.Equal(t, slices.Contains(p, a), slices.Contains(p, b), "a fallback request carried half the group: %v", fallbackRequests)
		}
	})
}
