package wgo

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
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
	"github.com/twmb/franz-go/pkg/sasl"

	"github.com/grafana/warpstream-go/pkg/internal/testkafka"
)

func TestKafkaDirectProducer_ImplementsDirectProducer(t *testing.T) {
	var _ DirectProducer = (*KafkaDirectProducer)(nil)
}

func TestKafkaDirectProducer_Produce(t *testing.T) {
	const (
		topicName     = "test-topic"
		numPartitions = int32(1)
		partition     = int32(0)
		// kfake assigns NodeID 0 to the single broker in a one-broker cluster.
		brokerNodeID = int32(0)
	)

	t.Run("produces a record successfully and round-trips via consumer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var vnet kfake.VirtualNetwork
			_, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName, testkafka.WithVirtualNetwork(&vnet))

			client, err := kgo.NewClient(kgo.SeedBrokers(clusterAddr), kgo.Dialer(vnet.DialContext))
			require.NoError(t, err)
			t.Cleanup(client.Close)

			// Fetch topic metadata to obtain the topic UUID. Both Topic (name) and TopicID
			// (UUID) are set in the ProduceRequest so the request is valid regardless of
			// which API version the connection negotiates: v0-v12 use the name, v13+ the UUID.
			metaResp, err := client.Request(t.Context(), &kmsg.MetadataRequest{
				Topics: []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(topicName)}},
			})
			require.NoError(t, err)
			meta := metaResp.(*kmsg.MetadataResponse)
			require.Len(t, meta.Topics, 1)
			topicID := meta.Topics[0].TopicID

			reg := prometheus.NewPedanticRegistry()
			topicIDFn := func(name string) ([16]byte, bool) {
				if name == topicName {
					return topicID, true
				}
				return [16]byte{}, false
			}
			m := newMetrics(reg)
			producer := newKafkaDirectProducer(client, nil, topicIDFn, 9, KafkaDirectProducerConfig{
				ProduceRequestTimeout:         time.Second,
				ProduceRequestTimeoutOverhead: time.Second,
			}, m)

			records := []*kgo.Record{{
				Topic:     topicName,
				Partition: partition,
				Key:       []byte("test-key"),
				Value:     []byte("test-value"),
				Timestamp: time.Now(),
			}}

			res := producer.ProduceSync(t.Context(), Agent{NodeID: brokerNodeID}, partitionsForTest(records))
			require.NoError(t, res.err)
			require.NoError(t, parseProduceResponse(res.resp))

			// Verify the record was actually stored by consuming it back.
			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topicName: {partition: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			fetches := consumer.PollFetches(t.Context())
			require.NoError(t, fetches.Err())
			require.Len(t, fetches.Records(), 1)
			assert.Equal(t, []byte("test-key"), fetches.Records()[0].Key)
			assert.Equal(t, []byte("test-value"), fetches.Records()[0].Value)

			// Counter ticked once on the successful Produce; no failures.
			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
				# HELP warpstream_produce_direct_requests_total Total number of direct Produce requests issued to a Warpstream agent, by routing-time agent state (healthy, or demoted if any partition in the attempt is a probe). Each retry counts as a separate request.
				# TYPE warpstream_produce_direct_requests_total counter
				warpstream_produce_direct_requests_total{agent_state="healthy"} 1
			`), "warpstream_produce_direct_requests_total", "warpstream_produce_direct_requests_failed_total"))

			res = producer.ProduceSync(t.Context(), Agent{NodeID: brokerNodeID, State: AgentStateDemoted}, partitionsForTest([]*kgo.Record{{
				Topic:     topicName,
				Partition: partition,
				Value:     []byte("probe"),
				Timestamp: time.Now(),
			}}))
			require.NoError(t, res.err)

			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
				# HELP warpstream_produce_direct_requests_total Total number of direct Produce requests issued to a Warpstream agent, by routing-time agent state (healthy, or demoted if any partition in the attempt is a probe). Each retry counts as a separate request.
				# TYPE warpstream_produce_direct_requests_total counter
				warpstream_produce_direct_requests_total{agent_state="demoted"} 1
				warpstream_produce_direct_requests_total{agent_state="healthy"} 1
			`), "warpstream_produce_direct_requests_total", "warpstream_produce_direct_requests_failed_total"))

			// The latency histogram carries no agent_state label, so both
			// successful calls land on the one success series.
			successCount, _ := histogramCountSum(t, m.produceDirectRequestLatencySuccess.(prometheus.Histogram))
			assert.Equal(t, uint64(2), successCount)
			assert.Equal(t, 1, testutil.CollectAndCount(reg, "warpstream_produce_direct_request_latency_seconds"))
		})
	})

	t.Run("merged same-partition batches round-trip as a single batch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var vnet kfake.VirtualNetwork
			_, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName, testkafka.WithVirtualNetwork(&vnet))

			client, err := kgo.NewClient(kgo.SeedBrokers(clusterAddr), kgo.Dialer(vnet.DialContext))
			require.NoError(t, err)
			t.Cleanup(client.Close)

			metaResp, err := client.Request(t.Context(), &kmsg.MetadataRequest{
				Topics: []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(topicName)}},
			})
			require.NoError(t, err)
			topicID := metaResp.(*kmsg.MetadataResponse).Topics[0].TopicID

			topicIDFn := func(name string) ([16]byte, bool) {
				if name == topicName {
					return topicID, true
				}
				return [16]byte{}, false
			}
			producer := newKafkaDirectProducer(client, nil, topicIDFn, 9, KafkaDirectProducerConfig{
				ProduceRequestTimeout:         time.Second,
				ProduceRequestTimeoutOverhead: time.Second,
			}, newMetrics(prometheus.NewPedanticRegistry()))

			// Two separately-encoded batches for the same partition, as the hedge
			// buffer accumulates across concurrent produces. Merging them must yield a
			// single RecordBatch: a partition carrying more than one batch is not a
			// valid produce payload (kfake rejects it). Values are large and
			// compressible so each batch takes the Snappy path, exercising the
			// decode+re-encode merge end to end.
			rec := func(key string) *kgo.Record {
				return &kgo.Record{Topic: topicName, Partition: partition, Key: []byte(key), Value: bytes.Repeat([]byte(key+"|"), 512), Timestamp: time.Now()}
			}
			batch1 := newEncodedTopicPartitionRecords(topicName, partition, []*kgo.Record{rec("k1"), rec("k2")})
			batch2 := newEncodedTopicPartitionRecords(topicName, partition, []*kgo.Record{rec("k3")})

			merged := mergePromisedRoutedBatchByTopicPartition([]promised[routedEncodedTopicPartitionRecords]{
				{item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: batch1, nodeID: brokerNodeID}},
				{item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: batch2, nodeID: brokerNodeID}},
			})
			require.Len(t, merged, 1)

			res := producer.ProduceSync(t.Context(), Agent{NodeID: brokerNodeID}, unrouteEncodedTopicPartitionRecords(merged))
			require.NoError(t, res.err)
			require.NoError(t, parseProduceResponse(res.resp))

			consumer, err := kgo.NewClient(
				kgo.SeedBrokers(clusterAddr),
				kgo.Dialer(vnet.DialContext),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
					topicName: {partition: kgo.NewOffset().AtStart()},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(consumer.Close)

			var got []*kgo.Record
			for len(got) < 3 {
				fetches := consumer.PollFetches(t.Context())
				require.NoError(t, fetches.Err())
				got = append(got, fetches.Records()...)
			}
			require.Len(t, got, 3)
			assert.Equal(t, bytes.Repeat([]byte("k1|"), 512), got[0].Value)
			assert.Equal(t, bytes.Repeat([]byte("k2|"), 512), got[1].Value)
			assert.Equal(t, bytes.Repeat([]byte("k3|"), 512), got[2].Value)
		})
	})

	t.Run("applies per-attempt timeout (TimeoutMillis on wire + client-side ctx deadline)", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var vnet kfake.VirtualNetwork
			cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName, testkafka.WithVirtualNetwork(&vnet))

			// Capture every Produce request that reaches the broker.
			type captured struct {
				timeoutMillis int32
			}
			var (
				seenMu sync.Mutex
				seen   []captured
				hold   = make(chan struct{})
				holdCh = sync.OnceFunc(func() { close(hold) })
			)
			t.Cleanup(holdCh)

			cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
				pr := req.(*kmsg.ProduceRequest)
				seenMu.Lock()
				seen = append(seen, captured{timeoutMillis: pr.TimeoutMillis})
				seenMu.Unlock()
				// Block to force the client-side deadline to fire.
				<-hold
				return nil, nil, false
			})

			client, err := kgo.NewClient(kgo.SeedBrokers(clusterAddr), kgo.Dialer(vnet.DialContext))
			require.NoError(t, err)
			t.Cleanup(client.Close)

			metaResp, err := client.Request(t.Context(), &kmsg.MetadataRequest{
				Topics: []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(topicName)}},
			})
			require.NoError(t, err)
			topicID := metaResp.(*kmsg.MetadataResponse).Topics[0].TopicID

			const (
				produceTimeout         = 250 * time.Millisecond
				produceTimeoutOverhead = 250 * time.Millisecond
			)
			reg := prometheus.NewPedanticRegistry()
			topicIDFn := func(name string) ([16]byte, bool) {
				if name == topicName {
					return topicID, true
				}
				return [16]byte{}, false
			}
			producer := newKafkaDirectProducer(client, nil, topicIDFn, 9, KafkaDirectProducerConfig{
				ProduceRequestTimeout:         produceTimeout,
				ProduceRequestTimeoutOverhead: produceTimeoutOverhead,
			}, newMetrics(reg))

			startedAt := time.Now()
			err = producer.ProduceSync(t.Context(), Agent{NodeID: brokerNodeID}, partitionsForTest([]*kgo.Record{{
				Topic: topicName, Partition: partition, Value: []byte("v"), Timestamp: time.Now(),
			}})).error()
			elapsed := time.Since(startedAt)

			// Verify (a) the per-attempt deadline fires on the client side as
			// context.DeadlineExceeded, and (b) under the fake clock it does so at
			// exactly the configured budget — no wall-clock slack to guess at.
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, produceTimeout+produceTimeoutOverhead, elapsed)

			holdCh()

			// Verify req.TimeoutMillis was set from cfg.ProduceRequestTimeout (not
			// the kmsg default 15000).
			seenMu.Lock()
			var firstTimeoutMillis int32
			if len(seen) > 0 {
				firstTimeoutMillis = seen[0].timeoutMillis
			}
			seenMu.Unlock()
			assert.Equal(t, int32(produceTimeout.Milliseconds()), firstTimeoutMillis, "req.TimeoutMillis must reflect cfg.ProduceRequestTimeout")

			// Failure was an attempt-timeout (DeadlineExceeded from inner ctx).
			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
				# HELP warpstream_produce_direct_requests_total Total number of direct Produce requests issued to a Warpstream agent, by routing-time agent state (healthy, or demoted if any partition in the attempt is a probe). Each retry counts as a separate request.
				# TYPE warpstream_produce_direct_requests_total counter
				warpstream_produce_direct_requests_total{agent_state="healthy"} 1
				# HELP warpstream_produce_direct_requests_failed_total Total number of direct Produce requests issued to a Warpstream agent that failed, by failure reason and routing-time agent state (healthy, or demoted if any partition in the attempt is a probe). The reason is a small set: canceled, timeout, transport, kafka_retriable_error, kafka_non_retriable_error, unknown, or a broker-call failure named unknown_broker, dial, tls, client_closed, or wire_other (a dial timeout is transport, not dial). Each retry counts as a separate request.
				# TYPE warpstream_produce_direct_requests_failed_total counter
				warpstream_produce_direct_requests_failed_total{agent_state="healthy",reason="timeout"} 1
			`), "warpstream_produce_direct_requests_total", "warpstream_produce_direct_requests_failed_total"))
		})
	})

	// A transport-OK response carrying a per-partition error code is a failure:
	// it must increment the failed counter (by classified reason) and observe
	// failure — not success — latency. Both the retriable and non-retriable
	// reason routings are covered.
	t.Run("per-partition error code with no transport error counts as a failure", func(t *testing.T) {
		cases := map[string]struct {
			errorCode int16
			wantErr   *kerr.Error
			reason    string
		}{
			"non-retriable code": {kerr.MessageTooLarge.Code, kerr.MessageTooLarge, "kafka_non_retriable_error"},
			"retriable code":     {kerr.NotLeaderForPartition.Code, kerr.NotLeaderForPartition, "kafka_retriable_error"},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var vnet kfake.VirtualNetwork
					cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName, testkafka.WithVirtualNetwork(&vnet))
					cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
						pr := req.(*kmsg.ProduceRequest)
						resp := pr.ResponseKind().(*kmsg.ProduceResponse)
						resp.Topics = []kmsg.ProduceResponseTopic{{
							Topic: topicName,
							Partitions: []kmsg.ProduceResponseTopicPartition{
								{Partition: partition, ErrorCode: tc.errorCode},
							},
						}}
						return resp, nil, true
					})

					client, err := kgo.NewClient(kgo.SeedBrokers(clusterAddr), kgo.Dialer(vnet.DialContext))
					require.NoError(t, err)
					t.Cleanup(client.Close)

					metaResp, err := client.Request(t.Context(), &kmsg.MetadataRequest{
						Topics: []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(topicName)}},
					})
					require.NoError(t, err)
					topicID := metaResp.(*kmsg.MetadataResponse).Topics[0].TopicID

					reg := prometheus.NewPedanticRegistry()
					topicIDFn := func(n string) ([16]byte, bool) {
						if n == topicName {
							return topicID, true
						}
						return [16]byte{}, false
					}
					m := newMetrics(reg)
					producer := newKafkaDirectProducer(client, nil, topicIDFn, 9, KafkaDirectProducerConfig{
						ProduceRequestTimeout:         time.Second,
						ProduceRequestTimeoutOverhead: time.Second,
					}, m)

					res := producer.ProduceSync(t.Context(), Agent{NodeID: brokerNodeID}, partitionsForTest([]*kgo.Record{{
						Topic: topicName, Partition: partition, Value: []byte("v"), Timestamp: time.Now(),
					}}))

					assert.False(t, res.succeeded())
					assert.ErrorIs(t, res.error(), tc.wantErr)

					require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
						# HELP warpstream_produce_direct_requests_failed_total Total number of direct Produce requests issued to a Warpstream agent that failed, by failure reason and routing-time agent state (healthy, or demoted if any partition in the attempt is a probe). The reason is a small set: canceled, timeout, transport, kafka_retriable_error, kafka_non_retriable_error, unknown, or a broker-call failure named unknown_broker, dial, tls, client_closed, or wire_other (a dial timeout is transport, not dial). Each retry counts as a separate request.
						# TYPE warpstream_produce_direct_requests_failed_total counter
						warpstream_produce_direct_requests_failed_total{agent_state="healthy",reason="%s"} 1
					`, tc.reason)), "warpstream_produce_direct_requests_failed_total"))

					successCount, _ := histogramCountSum(t, m.produceDirectRequestLatencySuccess.(prometheus.Histogram))
					assert.Equal(t, uint64(0), successCount)
					failureCount, _ := histogramCountSum(t, m.produceDirectRequestLatencyFailure.WithLabelValues(tc.reason).(prometheus.Histogram))
					assert.Equal(t, uint64(1), failureCount)
				})
			})
		}
	})

	t.Run("node missing from metadata is unknown_broker", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var vnet kfake.VirtualNetwork
			_, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName, testkafka.WithVirtualNetwork(&vnet))

			client, err := kgo.NewClient(kgo.SeedBrokers(clusterAddr), kgo.Dialer(vnet.DialContext))
			require.NoError(t, err)
			t.Cleanup(client.Close)

			metaResp, err := client.Request(t.Context(), &kmsg.MetadataRequest{
				Topics: []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(topicName)}},
			})
			require.NoError(t, err)
			topicID := metaResp.(*kmsg.MetadataResponse).Topics[0].TopicID

			reg := prometheus.NewPedanticRegistry()
			topicIDFn := func(name string) ([16]byte, bool) {
				if name == topicName {
					return topicID, true
				}
				return [16]byte{}, false
			}
			producer := newKafkaDirectProducer(client, nil, topicIDFn, 9, KafkaDirectProducerConfig{
				ProduceRequestTimeout:         time.Second,
				ProduceRequestTimeoutOverhead: time.Second,
			}, newMetrics(reg))

			const missingNodeID = int32(99)
			res := producer.ProduceSync(t.Context(), Agent{NodeID: missingNodeID}, partitionsForTest([]*kgo.Record{{
				Topic: topicName, Partition: partition, Value: []byte("v"), Timestamp: time.Now(),
			}}))

			require.ErrorContains(t, res.error(), "unknown broker")
			got := getProduceResultErr(res.error())
			assert.Equal(t, "unknown_broker", got.reason)
			assert.True(t, got.retriable)
			assert.Equal(t, kerr.BrokerNotAvailable.Code, got.code)

			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
				# HELP warpstream_produce_direct_requests_failed_total Total number of direct Produce requests issued to a Warpstream agent that failed, by failure reason and routing-time agent state (healthy, or demoted if any partition in the attempt is a probe). The reason is a small set: canceled, timeout, transport, kafka_retriable_error, kafka_non_retriable_error, unknown, or a broker-call failure named unknown_broker, dial, tls, client_closed, or wire_other (a dial timeout is transport, not dial). Each retry counts as a separate request.
				# TYPE warpstream_produce_direct_requests_failed_total counter
				warpstream_produce_direct_requests_failed_total{agent_state="healthy",reason="unknown_broker"} 1
			`), "warpstream_produce_direct_requests_failed_total"))
		})
	})
}

// TestKafkaDirectProducer_AbandonedAttempt verifies that abandoning an attempt
// does not fail siblings sharing the connection, lets new attempts pipeline on
// the live epoch while signaling busy, keeps healthy connections alive across
// sole abandonments, and resets stuck heads after the bounded drain grace.
func TestKafkaDirectProducer_AbandonedAttempt(t *testing.T) {
	const topicName = "test-topic"

	setup := func(t *testing.T) (*KafkaDirectProducer, func(), *atomic.Int32) {
		var vnet kfake.VirtualNetwork
		cluster, clusterAddr := testkafka.CreateCluster(t, 1, topicName, testkafka.WithVirtualNetwork(&vnet))

		releaseCh := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseCh) })
		t.Cleanup(release)

		var seen atomic.Int32
		cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			if seen.Add(1) == 1 {
				cluster.SleepControl(func() { <-releaseCh })
			}
			return nil, nil, false
		})

		conns := &connTracker{}
		client, err := kgo.NewClient(kgo.SeedBrokers(clusterAddr), kgo.Dialer(conns.dialer(vnet.DialContext)), kgo.WithHooks(conns))
		require.NoError(t, err)
		t.Cleanup(client.Close)
		metaResp, err := client.Request(t.Context(), kmsg.NewPtrMetadataRequest())
		require.NoError(t, err)
		topicID := metaResp.(*kmsg.MetadataResponse).Topics[0].TopicID
		producer := newKafkaDirectProducer(client, conns, func(string) ([16]byte, bool) { return topicID, true }, ProduceAPIVersion, KafkaDirectProducerConfig{
			ProduceRequestTimeout:         time.Minute,
			ProduceRequestTimeoutOverhead: time.Second,
		}, newMetrics(prometheus.NewPedanticRegistry()))
		return producer, release, &seen
	}

	produce := func(producer *KafkaDirectProducer, ctx context.Context, v string) <-chan ProduceResult {
		done := make(chan ProduceResult, 1)
		go func() {
			done <- producer.ProduceSync(ctx, Agent{NodeID: 0}, partitionsForTest([]*kgo.Record{{Topic: topicName, Partition: 0, Value: []byte(v), Timestamp: time.Now()}}))
		}()
		synctest.Wait()
		return done
	}

	t.Run("queued sibling and pipelined attempt survive abandonment", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			producer, release, seen := setup(t)
			defer release()

			heldCtx, cancelHeld := context.WithCancel(t.Context())
			held := produce(producer, heldCtx, "held")
			queued := produce(producer, t.Context(), "queued")

			cancelHeld()
			synctest.Wait()
			require.ErrorIs(t, (<-held).error(), context.Canceled)
			require.True(t, producer.abandonedInFlight(0))

			pipelined := produce(producer, t.Context(), "pipelined")

			release()
			require.NoError(t, (<-queued).error())
			require.NoError(t, (<-pipelined).error())
			synctest.Wait()
			assert.Equal(t, int32(3), seen.Load())
			require.False(t, producer.abandonedInFlight(0))
		})
	})

	t.Run("resets stuck connection after full drain grace when all in-flight attempts are abandoned", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			producer, release, _ := setup(t)
			defer release()

			heldCtx, cancelHeld := context.WithCancel(t.Context())
			queuedCtx, cancelQueued := context.WithCancel(t.Context())
			held := produce(producer, heldCtx, "held")
			queued := produce(producer, queuedCtx, "queued")

			cancelHeld()
			abandonedAt := time.Now()
			synctest.Wait()
			require.ErrorIs(t, (<-held).error(), context.Canceled)

			cancelQueued()
			synctest.Wait()
			require.ErrorIs(t, (<-queued).error(), context.Canceled)
			// Abandoning the last live attempt keeps the connection alive until abandonedDrainGrace.
			require.True(t, producer.abandonedInFlight(0))

			time.Sleep(abandonedDrainGrace - time.Millisecond)
			synctest.Wait()
			require.True(t, producer.abandonedInFlight(0))

			time.Sleep(2 * time.Millisecond)
			synctest.Wait()
			require.False(t, producer.abandonedInFlight(0))

			after := produce(producer, t.Context(), "after")
			require.NoError(t, (<-after).error())
			assert.GreaterOrEqual(t, time.Since(abandonedAt), abandonedDrainGrace)
		})
	})

	t.Run("resets stuck head after drain grace with retriable timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			producer, release, _ := setup(t)
			defer release()

			heldCtx, cancelHeld := context.WithCancel(t.Context())
			held := produce(producer, heldCtx, "held")
			sibling := produce(producer, t.Context(), "sibling")

			cancelHeld()
			synctest.Wait()
			require.ErrorIs(t, (<-held).error(), context.Canceled)

			time.Sleep(abandonedDrainGrace)
			synctest.Wait()

			siblingErr := (<-sibling).error()
			require.Error(t, siblingErr)
			require.True(t, getProduceResultErr(siblingErr).retriable, "got non-retriable error: %v", siblingErr)
			require.False(t, producer.abandonedInFlight(0))
		})
	})

	t.Run("stale drain timer callback after finish does not cancel live epoch", func(t *testing.T) {
		g := &agentGate{}
		epoch, t1, err := g.enter(t.Context())
		require.NoError(t, err)
		_, t2, err := g.enter(t.Context())
		require.NoError(t, err)

		g.abandon(t1, time.Hour)
		staleGen := g.drainGen
		g.finish(t1)

		// Simulates an AfterFunc callback that started before Stop() and
		// acquired g.mu after finish() drained the last abandoned attempt.
		g.onDrainTimer(staleGen)
		require.NoError(t, epoch.Err())

		// A fresh abandonment in the same epoch must also ignore the stale callback.
		_, t3, err := g.enter(t.Context())
		require.NoError(t, err)
		g.abandon(t2, time.Hour)
		g.onDrainTimer(staleGen)
		require.NoError(t, epoch.Err())
		g.finish(t2)
		g.finish(t3)
	})

	t.Run("overlapping abandonments advance drain deadline without resetting epoch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g := &agentGate{}
			epoch, t1, err := g.enter(t.Context())
			require.NoError(t, err)
			_, t2, err := g.enter(t.Context())
			require.NoError(t, err)

			g.abandon(t1, 3*time.Second)
			time.Sleep(2 * time.Second)
			g.abandon(t2, 3*time.Second)
			g.finish(t1)

			// Past t1's original 3s deadline, t2 still has 2s of grace left.
			time.Sleep(2 * time.Second)
			synctest.Wait()
			require.NoError(t, epoch.Err())
			require.True(t, g.isBusy())

			g.finish(t2)
			require.NoError(t, epoch.Err())
			require.False(t, g.isBusy())

			nextEpoch, t3, err := g.enter(t.Context())
			require.NoError(t, err)
			assert.Same(t, epoch, nextEpoch)
			g.finish(t3)
		})
	})

	t.Run("admissions pause while reset epoch unwinds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g := &agentGate{}
			epoch, t1, err := g.enter(t.Context())
			require.NoError(t, err)

			g.abandon(t1, time.Second)
			time.Sleep(time.Second)
			synctest.Wait()
			require.ErrorIs(t, context.Cause(epoch), context.DeadlineExceeded)

			entered := make(chan context.Context, 1)
			go func() {
				next, t2, enterErr := g.enter(t.Context())
				require.NoError(t, enterErr)
				entered <- next
				g.finish(t2)
			}()
			synctest.Wait()
			select {
			case <-entered:
				t.Fatal("enter admitted before reset epoch unwound")
			default:
			}

			g.finish(t1)
			nextEpoch := <-entered
			assert.NotSame(t, epoch, nextEpoch)
			require.NoError(t, nextEpoch.Err())
		})
	})

	t.Run("retiring a purged gate cancels its epoch when idle or after draining", func(t *testing.T) {
		g := &agentGate{}
		epoch, t1, err := g.enter(t.Context())
		require.NoError(t, err)
		g.finish(t1)

		g.retire()
		require.ErrorIs(t, epoch.Err(), context.Canceled)

		g2 := &agentGate{}
		epoch2, t2, err := g2.enter(t.Context())
		require.NoError(t, err)
		g2.retire()
		require.NoError(t, epoch2.Err())
		g2.finish(t2)
		require.ErrorIs(t, epoch2.Err(), context.Canceled)
	})

	t.Run("produce after close is rejected without starting a worker", func(t *testing.T) {
		producer := newKafkaDirectProducer(nil, nil, func(string) ([16]byte, bool) { return [16]byte{}, true }, ProduceAPIVersion, KafkaDirectProducerConfig{
			ProduceRequestTimeout:         time.Second,
			ProduceRequestTimeoutOverhead: time.Second,
		}, newMetrics(prometheus.NewPedanticRegistry()))
		producer.close()

		res := producer.ProduceSync(t.Context(), Agent{NodeID: 0}, partitionsForTest([]*kgo.Record{{
			Topic: topicName, Partition: 0, Value: []byte("v"), Timestamp: time.Now(),
		}}))
		require.ErrorIs(t, res.error(), kgo.ErrClientClosed)
	})

	t.Run("retainAgents sweeps gates recreated for departed agents", func(t *testing.T) {
		producer := newKafkaDirectProducer(nil, nil, func(string) ([16]byte, bool) { return [16]byte{}, true }, ProduceAPIVersion, KafkaDirectProducerConfig{
			ProduceRequestTimeout:         time.Second,
			ProduceRequestTimeoutOverhead: time.Second,
		}, newMetrics(prometheus.NewPedanticRegistry()))
		defer producer.close()

		keepEpoch, keepTicket, err := producer.gate(1).enter(t.Context())
		require.NoError(t, err)
		producer.gate(1).finish(keepTicket)

		staleEpoch, staleTicket, err := producer.gate(2).enter(t.Context())
		require.NoError(t, err)
		producer.gate(2).finish(staleTicket)

		producer.retainAgents([]int32{1})
		require.NoError(t, keepEpoch.Err())
		require.ErrorIs(t, staleEpoch.Err(), context.Canceled)
		_, ok := producer.gates.Load(int32(2))
		require.False(t, ok)
	})

	// newResetClient returns a producer whose client pauses OnBrokerRead for a
	// failed produce read until releaseRead, and OnBrokerWrite for a Metadata
	// request while holdMetadataWrite is set, until releaseWrite. With
	// saslLifetime, the cluster requires SASL PLAIN and expires sessions after it.
	type resetClient struct {
		producer          *KafkaDirectProducer
		client            *kgo.Client
		topicID           [16]byte
		inReadHook        chan struct{}
		releaseRead       func()
		releaseBroker     func()
		holdMetadataWrite atomic.Bool
		inWriteHook       chan struct{}
		releaseWrite      func()
	}
	newResetClient := func(t *testing.T, holdFirstProduce bool, saslLifetime time.Duration) *resetClient {
		var vnet kfake.VirtualNetwork
		clusterOpts := []testkafka.Opt{testkafka.WithVirtualNetwork(&vnet)}
		var clientOpts []kgo.Opt
		if saslLifetime > 0 {
			clusterOpts = append(clusterOpts, testkafka.WithKfakeOpts(
				kfake.EnableSASL(),
				kfake.Superuser("PLAIN", "user", "pass"),
				kfake.BrokerConfigs(map[string]string{"connections.max.reauth.ms": strconv.FormatInt(saslLifetime.Milliseconds(), 10)}),
			))
			clientOpts = append(clientOpts, kgo.SASL(plainAuth{user: "user", pass: "pass"}))
		}
		cluster, clusterAddr := testkafka.CreateCluster(t, 1, topicName, clusterOpts...)
		rc := &resetClient{inReadHook: make(chan struct{}), inWriteHook: make(chan struct{})}

		releaseBrokerCh := make(chan struct{})
		rc.releaseBroker = sync.OnceFunc(func() { close(releaseBrokerCh) })
		t.Cleanup(rc.releaseBroker)
		var seen atomic.Int32
		cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			if seen.Add(1) == 1 && holdFirstProduce {
				cluster.SleepControl(func() { <-releaseBrokerCh })
			}
			return nil, nil, false
		})

		releaseReadCh := make(chan struct{})
		rc.releaseRead = sync.OnceFunc(func() { close(releaseReadCh) })
		t.Cleanup(rc.releaseRead)
		readHook := brokerReadHookFunc(func(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
			if key == int16(kmsg.Produce) && err != nil {
				close(rc.inReadHook)
				<-releaseReadCh
			}
		})
		releaseWriteCh := make(chan struct{})
		rc.releaseWrite = sync.OnceFunc(func() { close(releaseWriteCh) })
		t.Cleanup(rc.releaseWrite)
		writeHook := brokerWriteHookFunc(func(meta kgo.BrokerMetadata, key int16) {
			if meta.NodeID == 0 && key == int16(kmsg.Metadata) && rc.holdMetadataWrite.CompareAndSwap(true, false) {
				close(rc.inWriteHook)
				<-releaseWriteCh
			}
		})

		conns := &connTracker{}
		client, err := kgo.NewClient(append([]kgo.Opt{
			kgo.SeedBrokers(clusterAddr),
			kgo.Dialer(conns.dialer(vnet.DialContext)),
			kgo.WithHooks(readHook, writeHook, conns),
		}, clientOpts...)...)
		require.NoError(t, err)
		t.Cleanup(client.Close)
		rc.client = client

		metaResp, err := client.Request(t.Context(), kmsg.NewPtrMetadataRequest())
		require.NoError(t, err)
		rc.topicID = metaResp.(*kmsg.MetadataResponse).Topics[0].TopicID
		rc.producer = newKafkaDirectProducer(client, conns, func(string) ([16]byte, bool) { return rc.topicID, true }, ProduceAPIVersion, KafkaDirectProducerConfig{
			ProduceRequestTimeout:         time.Minute,
			ProduceRequestTimeoutOverhead: time.Second,
		}, newMetrics(prometheus.NewPedanticRegistry()))
		t.Cleanup(rc.producer.close)
		return rc
	}

	for _, tc := range []struct {
		wait         time.Duration
		saslLifetime time.Duration
		// recreate replaces the agent's gate after the reset.
		recreate bool
	}{
		{wait: 0},
		{wait: time.Second},
		// The session expires before the reset, so franz-go would park the next
		// request for re-authentication behind the old connection's unread response.
		{saslLifetime: 3 * time.Second},
		// The old reader stays paused long after the reset.
		{wait: 5 * time.Second, saslLifetime: 3 * time.Second},
		{saslLifetime: 3 * time.Second, recreate: true},
	} {
		t.Run(fmt.Sprintf("post-reset request never rides the dying connection, %s after reset, SASL lifetime %s, recreate gate %t", tc.wait, tc.saslLifetime, tc.recreate), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rc := newResetClient(t, true, tc.saslLifetime)

				heldCtx, cancelHeld := context.WithCancel(t.Context())
				held := produce(rc.producer, heldCtx, "held")
				cancelHeld()
				synctest.Wait()
				require.ErrorIs(t, (<-held).error(), context.Canceled)

				// Trigger the drain-grace reset; OnBrokerRead pauses right before cxn.die().
				time.Sleep(abandonedDrainGrace)
				synctest.Wait()
				<-rc.inReadHook
				time.Sleep(tc.wait)
				synctest.Wait()
				if tc.recreate {
					rc.producer.retainAgents(nil)
				}

				// The old connection's reader is still paused, so anything queued
				// on it could not complete: success means a new connection.
				after := produce(rc.producer, t.Context(), "after")
				if tc.saslLifetime > 0 {
					// Let the old connection die while the request waits.
					time.Sleep(time.Second)
					synctest.Wait()
					rc.releaseRead()
				}
				require.NoError(t, (<-after).error())

				rc.releaseRead()
				rc.releaseBroker()
			})
		})
	}

	for _, tc := range []struct {
		name string
		// warm opens the agent's produce connection before the reset.
		warm         func(t *testing.T, rc *resetClient)
		saslLifetime time.Duration
		// beforeNext runs after the worker drops the canceled attempt.
		beforeNext func()
	}{
		{name: "warmed by the producer", warm: func(t *testing.T, rc *resetClient) {
			require.NoError(t, (<-produce(rc.producer, t.Context(), "warm")).error())
		}},
		{name: "warmed by a raw produce request", warm: func(t *testing.T, rc *resetClient) {
			req, _, err := buildMultiTopicProduceRequestFromEncoded(ProduceAPIVersion, func(string) ([16]byte, bool) { return rc.topicID, true },
				partitionsForTest([]*kgo.Record{{Topic: topicName, Partition: 0, Value: []byte("raw"), Timestamp: time.Now()}}))
			require.NoError(t, err)
			_, err = rc.client.Broker(0).Request(t.Context(), req)
			require.NoError(t, err)
		}},
		{name: "gate recreated after the agent left the pool", warm: func(t *testing.T, rc *resetClient) {
			require.NoError(t, (<-produce(rc.producer, t.Context(), "warm")).error())
			rc.producer.retainAgents(nil)
		}},
		{
			name: "SASL re-authentication due on the next request",
			warm: func(t *testing.T, rc *resetClient) {
				require.NoError(t, (<-produce(rc.producer, t.Context(), "warm")).error())
			},
			// franz-go re-authenticates about 1s before the lifetime ends: here,
			// after the canceled attempt is dropped but before the next request.
			saslLifetime: 6 * time.Second,
			beforeNext:   func() { time.Sleep(3 * time.Second) },
		},
	} {
		t.Run("reset of an attempt canceled before its write keeps the agent usable, "+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rc := newResetClient(t, false, tc.saslLifetime)
				tc.warm(t, rc)

				// Occupy the broker's serial request worker so the next produce
				// stays queued in franz-go, never written.
				rc.holdMetadataWrite.Store(true)
				go func() { _, _ = rc.client.Broker(0).Request(context.Background(), kmsg.NewPtrMetadataRequest()) }()
				<-rc.inWriteHook

				queuedCtx, cancelQueued := context.WithCancel(t.Context())
				queued := produce(rc.producer, queuedCtx, "queued")
				cancelQueued()
				synctest.Wait()
				require.ErrorIs(t, (<-queued).error(), context.Canceled)
				time.Sleep(abandonedDrainGrace)
				synctest.Wait()

				// The only agent: the next request must succeed once the worker
				// resumes and drops the canceled, unwritten attempt.
				var next <-chan ProduceResult
				if tc.beforeNext == nil {
					next = produce(rc.producer, t.Context(), "waiting")
				}
				rc.releaseWrite()
				if tc.beforeNext != nil {
					synctest.Wait()
					tc.beforeNext()
					next = produce(rc.producer, t.Context(), "next")
				}
				require.NoError(t, (<-next).error())
			})
		})
	}
}

// plainAuth is a minimal SASL PLAIN mechanism.
type plainAuth struct{ user, pass string }

func (plainAuth) Name() string { return "PLAIN" }

func (a plainAuth) Authenticate(context.Context, string) (sasl.Session, []byte, error) {
	return plainSession{}, []byte("\x00" + a.user + "\x00" + a.pass), nil
}

type plainSession struct{}

func (plainSession) Challenge([]byte) (bool, []byte, error) { return true, nil, nil }

type brokerReadHookFunc func(meta kgo.BrokerMetadata, key int16, bytesRead int, readWait, timeToRead time.Duration, err error)

func (f brokerReadHookFunc) OnBrokerRead(meta kgo.BrokerMetadata, key int16, bytesRead int, readWait, timeToRead time.Duration, err error) {
	f(meta, key, bytesRead, readWait, timeToRead, err)
}

type brokerWriteHookFunc func(meta kgo.BrokerMetadata, key int16)

func (f brokerWriteHookFunc) OnBrokerWrite(meta kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	f(meta, key)
}

// partitionsForTest groups records by (topic, partition) and encodes each into
// an encodedTopicPartitionRecords, the input the DirectProducer chain takes.
func partitionsForTest(records []*kgo.Record) []encodedTopicPartitionRecords {
	groups := make(map[topicPartition]*topicPartitionRecords)
	var order []topicPartition
	for _, r := range records {
		key := topicPartition{topic: r.Topic, partition: r.Partition}
		g, ok := groups[key]
		if !ok {
			g = &topicPartitionRecords{topic: r.Topic, partition: r.Partition}
			groups[key] = g
			order = append(order, key)
		}
		g.records = append(g.records, r)
	}
	out := make([]encodedTopicPartitionRecords, 0, len(order))
	for _, k := range order {
		g := groups[k]
		out = append(out, newEncodedTopicPartitionRecords(g.topic, g.partition, g.records))
	}
	return out
}

// TestRetirableConn_FranzGoWritesEachRequestWhole pins the franz-go behaviour
// retirableConn.Write relies on to spot produce requests: each request reaches
// the connection in one Write call, a 4-byte size then the API key. If a
// franz-go upgrade splits or coalesces requests, this fails.
func TestRetirableConn_FranzGoWritesEachRequestWhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const topic = "test-topic"
		vnet := &kfake.VirtualNetwork{}
		_, addr := testkafka.CreateCluster(t, 1, topic, testkafka.WithVirtualNetwork(vnet))

		var mu sync.Mutex
		var writes [][]byte
		dial := func(ctx context.Context, network, host string) (net.Conn, error) {
			conn, err := vnet.DialContext(ctx, network, host)
			if err != nil {
				return nil, err
			}
			return &writeRecordingConn{Conn: conn, record: func(b []byte) {
				mu.Lock()
				writes = append(writes, bytes.Clone(b))
				mu.Unlock()
			}}, nil
		}
		c, err := NewWarpstreamClient(nil, prometheus.NewPedanticRegistry(), append(testWarpstreamOpts(addr, topic), WithDialer(dial))...)
		require.NoError(t, err)
		t.Cleanup(c.Close)

		// Incompressible and larger than any write buffer, so a split would show.
		value := make([]byte, 512<<10)
		_, _ = rand.NewChaCha8([32]byte{}).Read(value)
		results := c.ProduceSync(t.Context(), []*kgo.Record{{Topic: topic, Partition: 0, Value: value, Timestamp: time.Now()}})
		require.Len(t, results, 1)
		require.NoError(t, results[0].Err)

		mu.Lock()
		defer mu.Unlock()
		var produces int
		for _, b := range writes {
			require.GreaterOrEqual(t, len(b), 6, "a write is shorter than a request header")
			require.Equal(t, len(b)-4, int(binary.BigEndian.Uint32(b)), "a write is not exactly one request")
			if int16(binary.BigEndian.Uint16(b[4:])) == kmsg.Produce.Int16() {
				produces++
			}
		}
		require.Positive(t, produces, "no produce request was written")
	})
}

type writeRecordingConn struct {
	net.Conn
	record func([]byte)
}

func (c *writeRecordingConn) Write(b []byte) (int, error) {
	c.record(b)
	return c.Conn.Write(b)
}
