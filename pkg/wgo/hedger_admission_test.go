package wgo

import (
	"context"
	"slices"
	"sync"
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

func TestHedger_HedgeGroupCreditsAllPartitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		releaseSecond := make(chan struct{})
		producer := newMockDirectProducer()
		producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			first := false
			codes := map[topicPartition]int16{}
			for _, p := range parts {
				if p.partition == 2 {
					first = true
				}
				codes[topicPartition{p.topic, p.partition}] = 0
			}
			if !first {
				<-releaseSecond
			}
			return admissionSplitResponse(codes), nil
		}
		strategy := &mockPartitionAssignmentStrategy{candidates: map[partitionKey][]Agent{
			{"t", 0}: healthyAgents(1, 2), {"t", 1}: healthyAgents(1, 2),
		}}
		h := NewHedger(producer, NewAverageAgentStatsTracker(), strategy, HealthCheckConfig{}, HedgerConfig{MaxHedgeAgents: 2}, time.Millisecond, 512, newMetrics(prometheus.NewRegistry()), nil)
		makePart := func(p int32, n int) encodedTopicPartitionRecords {
			return newEncodedTopicPartitionRecords("t", p, []*kgo.Record{{Value: make([]byte, n), Timestamp: time.UnixMilli(1000)}})
		}
		h.hedgeBuffer.Add(context.Background(), promised[routedEncodedTopicPartitionRecords]{item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: makePart(2, 180), nodeID: 2}, done: func(ProduceResult) {}})
		out := make(chan hedgerProduceResult, 1)
		go func() {
			out <- h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{makePart(0, 150), makePart(1, 150)}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
		}()
		synctest.Wait()
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		var result hedgerProduceResult
		early := false
		select {
		case result = <-out:
			early = true
		default:
		}
		close(releaseSecond)
		synctest.Wait()
		if !early {
			result = <-out
		}
		h.Close()
		assert.False(t, early)
		assert.NoError(t, result.result.error())
		// The other caller's record is flushed alone; our group goes out whole.
		assert.ElementsMatch(t, []map[int32][]int{{2: {180}}, {0: {150}, 1: {150}}}, carriedRecordSizes(producer.recordedCalls()))
	})
}

func admissionSplitResponse(errCodes map[topicPartition]int16) *kmsg.ProduceResponse {
	resp := &kmsg.ProduceResponse{}
	byTopic := map[string]int{}
	for tp, code := range errCodes {
		idx, ok := byTopic[tp.topic]
		if !ok {
			idx = len(resp.Topics)
			byTopic[tp.topic] = idx
			resp.Topics = append(resp.Topics, kmsg.ProduceResponseTopic{Topic: tp.topic})
		}
		resp.Topics[idx].Partitions = append(resp.Topics[idx].Partitions, kmsg.ProduceResponseTopicPartition{Partition: tp.partition, ErrorCode: code})
	}
	return resp
}

// foreignRecordSize is the value size marking another caller's records.
const foreignRecordSize = 100

func TestHedger_HedgeGroupDoesNotCreditOtherCallersRecords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		releaseSecond := make(chan struct{})
		producer := newMockDirectProducer()
		producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			codes := map[topicPartition]int16{}
			foreign := false
			for _, p := range parts {
				codes[topicPartition{p.topic, p.partition}] = 0
				for _, r := range decodeBatch(p.encoded) {
					foreign = foreign || len(r.Value) == foreignRecordSize
				}
			}
			// A request carrying only the hedge group's records is held and then
			// fails; any request that also carries the other caller's records
			// succeeds at once, whatever the physical layout.
			if !foreign {
				<-releaseSecond
				for tp := range codes {
					codes[tp] = kerr.RequestTimedOut.Code
				}
			}
			return admissionSplitResponse(codes), nil
		}
		strategy := &mockPartitionAssignmentStrategy{candidates: map[partitionKey][]Agent{
			{"t", 0}: healthyAgents(1, 2), {"t", 1}: healthyAgents(1, 2),
		}}
		h := NewHedger(producer, NewAverageAgentStatsTracker(), strategy, HealthCheckConfig{}, HedgerConfig{MaxHedgeAgents: 2}, time.Millisecond, 700, newMetrics(prometheus.NewRegistry()), nil)
		makePart := func(p int32, n int) encodedTopicPartitionRecords {
			return newEncodedTopicPartitionRecords("t", p, []*kgo.Record{{Value: make([]byte, n), Timestamp: time.UnixMilli(1000)}})
		}
		// Both partitions have another caller's records in the existing buffer.
		for _, p := range []int32{0, 1} {
			h.hedgeBuffer.Add(context.Background(), promised[routedEncodedTopicPartitionRecords]{
				item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: makePart(p, foreignRecordSize), nodeID: 2},
				done: func(ProduceResult) {},
			})
		}
		out := make(chan hedgerProduceResult, 1)
		go func() {
			out <- h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{makePart(0, 150), makePart(1, 150)}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
		}()
		synctest.Wait()
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		var result hedgerProduceResult
		early := false
		select {
		case result = <-out:
			early = true
		default:
		}
		close(releaseSecond)
		synctest.Wait()
		if !early {
			result = <-out
		}
		h.Close()
		assert.False(t, early)
		assert.ErrorIs(t, result.result.error(), kerr.RequestTimedOut)
		// The other caller's records are flushed apart from our group.
		assert.ElementsMatch(t, []map[int32][]int{{0: {foreignRecordSize}, 1: {foreignRecordSize}}, {0: {150}, 1: {150}}}, carriedRecordSizes(producer.recordedCalls()))
	})
}

func TestHedger_HedgeGroupPreservesTerminalFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		releaseTerminal := make(chan struct{})
		producer := newMockDirectProducer()
		producer.respFn = func(nodeID int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			codes := map[topicPartition]int16{}
			first := false
			for _, p := range parts {
				first = first || p.partition == 2
				codes[topicPartition{p.topic, p.partition}] = 0
			}
			if nodeID == 2 {
				if first {
					return nil, context.DeadlineExceeded
				}
				<-releaseTerminal
				for tp := range codes {
					codes[tp] = kerr.TopicAuthorizationFailed.Code
				}
			}
			return admissionSplitResponse(codes), nil
		}
		strategy := &mockPartitionAssignmentStrategy{candidates: map[partitionKey][]Agent{
			{"t", 0}: healthyAgents(1, 2, 3), {"t", 1}: healthyAgents(1, 2, 3),
		}}
		h := NewHedger(producer, NewAverageAgentStatsTracker(), strategy, HealthCheckConfig{}, HedgerConfig{MaxHedgeAgents: 3}, time.Millisecond, 512, newMetrics(prometheus.NewRegistry()), nil)
		makePart := func(p int32, n int) encodedTopicPartitionRecords {
			return newEncodedTopicPartitionRecords("t", p, []*kgo.Record{{Value: make([]byte, n), Timestamp: time.UnixMilli(1000)}})
		}
		h.hedgeBuffer.Add(context.Background(), promised[routedEncodedTopicPartitionRecords]{
			item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: makePart(2, 180), nodeID: 2},
			done: func(ProduceResult) {},
		})
		out := make(chan hedgerProduceResult, 1)
		go func() {
			out <- h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{makePart(0, 150), makePart(1, 150)}, newHedgerCandidates(strategy, 3), hedgeTriggerPrimaryFailure)
		}()
		synctest.Wait()
		time.Sleep(5 * time.Millisecond)
		synctest.Wait()
		var result hedgerProduceResult
		early := false
		select {
		case result = <-out:
			early = true
		default:
		}
		close(releaseTerminal)
		synctest.Wait()
		if !early {
			result = <-out
		}
		h.Close()
		calls := producer.recordedCalls()
		assert.False(t, early)
		assert.ErrorIs(t, result.result.error(), kerr.TopicAuthorizationFailed)
		assert.NotContains(t, producer.recordedCallNodeIDs(), int32(3))
		// The terminal error comes from the request carrying our whole group.
		assert.ElementsMatch(t, []map[int32][]int{{2: {180}}, {0: {150}, 1: {150}}}, carriedRecordSizes(calls))
	})
}

func hedgeSplitTestPart(p int32, n int) encodedTopicPartitionRecords {
	return newEncodedTopicPartitionRecords("t", p, []*kgo.Record{{Value: make([]byte, n), Timestamp: time.UnixMilli(1000)}})
}

func hedgeSplitTestResponse(parts []encodedTopicPartitionRecords) *kmsg.ProduceResponse {
	codes := map[topicPartition]int16{}
	for _, p := range parts {
		codes[topicPartition{p.topic, p.partition}] = 0
	}
	return admissionSplitResponse(codes)
}

func newHedgeSplitTestHedger(producer DirectProducer, maxAgents int, linger time.Duration, budget int32, parts ...int32) (*Hedger, *metrics, *mockPartitionAssignmentStrategy) {
	cands := map[partitionKey][]Agent{}
	ids := make([]int32, 0, maxAgents)
	for i := 1; i <= maxAgents; i++ {
		ids = append(ids, int32(i))
	}
	for _, p := range parts {
		cands[partitionKey{"t", p}] = healthyAgents(ids...)
	}
	strategy := &mockPartitionAssignmentStrategy{candidates: cands}
	m := newMetrics(prometheus.NewRegistry())
	return NewHedger(producer, NewAverageAgentStatsTracker(), strategy, HealthCheckConfig{}, HedgerConfig{MaxHedgeAgents: maxAgents}, linger, budget, m, nil), m, strategy
}

func hedgeSplitTestEstimate(n int) int64 {
	return routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: hedgeSplitTestPart(0, n)}.uncompressedWireBytes()
}

// carriedRecordSizes returns, per call, each partition's record value sizes. It
// is order-independent within a call; callers compare calls with ElementsMatch.
func carriedRecordSizes(calls []mockDirectProducerCall) []map[int32][]int {
	out := make([]map[int32][]int, len(calls))
	for i, c := range calls {
		out[i] = map[int32][]int{}
		for _, p := range c.partitions {
			for _, r := range decodeBatch(p.encoded) {
				out[i][p.partition] = append(out[i][p.partition], len(r.Value))
			}
			slices.Sort(out[i][p.partition])
		}
	}
	return out
}

// carriedPartitions returns each recorded call's partitions in a stable order.
func carriedPartitions(calls []mockDirectProducerCall) [][]int32 {
	out := make([][]int32, len(calls))
	for i, c := range calls {
		for _, p := range c.partitions {
			out[i] = append(out[i], p.partition)
		}
		slices.Sort(out[i])
	}
	return out
}

func TestHedger_OversizedGroupIsOneRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := newMockDirectProducer()
		producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			return hedgeSplitTestResponse(parts), nil
		}
		// Every entry fits the budget but the group of three does not.
		h, _, strategy := newHedgeSplitTestHedger(producer, 2, time.Millisecond, 512, 0, 1, 2)
		res := h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{hedgeSplitTestPart(0, 300), hedgeSplitTestPart(1, 300), hedgeSplitTestPart(2, 300)}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
		h.Close()
		assert.NoError(t, res.result.error())
		assert.Equal(t, [][]int32{{0, 1, 2}}, carriedPartitions(producer.recordedCalls()))
		assert.Equal(t, 2, res.attempts)
	})
}

func TestHedger_RetryWaitsForGroupResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		producer := newMockDirectProducer()
		producer.respFn = func(node int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			if node == 2 {
				<-release
				return nil, context.DeadlineExceeded
			}
			return hedgeSplitTestResponse(parts), nil
		}
		h, _, strategy := newHedgeSplitTestHedger(producer, 3, time.Millisecond, 512, 0, 1)
		out := make(chan hedgerProduceResult, 1)
		go func() {
			out <- h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{hedgeSplitTestPart(0, 300), hedgeSplitTestPart(1, 300)}, newHedgerCandidates(strategy, 3), hedgeTriggerPrimaryFailure)
		}()
		synctest.Wait()
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		assert.NotContains(t, producer.recordedCallNodeIDs(), int32(3))
		close(release)
		synctest.Wait()
		res := <-out
		h.Close()
		assert.NoError(t, res.result.error())
		assert.Equal(t, []int32{2, 3}, producer.recordedCallNodeIDs())
	})
}

func TestHedger_CancelWithPendingGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		producer := newMockDirectProducer()
		producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			<-release
			return hedgeSplitTestResponse(parts), nil
		}
		h, _, strategy := newHedgeSplitTestHedger(producer, 2, time.Millisecond, 512, 0, 1)
		ctx, cancel := context.WithCancel(context.Background())
		out := make(chan hedgerProduceResult, 1)
		go func() {
			out <- h.runHedgingAttempts(ctx, 1, []encodedTopicPartitionRecords{hedgeSplitTestPart(0, 300), hedgeSplitTestPart(1, 300)}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
		}()
		synctest.Wait()
		time.Sleep(5 * time.Millisecond)
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case res := <-out:
			assert.ErrorIs(t, res.result.error(), context.Canceled)
		default:
			t.Fatal("hedger did not return after cancel while the group was pending")
		}
		// The cancelled group's records stay accounted until their request ends.
		assert.Positive(t, h.hedgeBuffer.BufferedRecords())
		close(release)
		synctest.Wait()
		h.Close()
		assert.Zero(t, h.hedgeBuffer.BufferedRecords())
	})
}

func TestHedger_DeadlineWithPendingGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		producer := newMockDirectProducer()
		producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			<-release
			return hedgeSplitTestResponse(parts), nil
		}
		h, _, strategy := newHedgeSplitTestHedger(producer, 2, time.Millisecond, 512, 0, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		res := h.runHedgingAttempts(ctx, 1, []encodedTopicPartitionRecords{hedgeSplitTestPart(0, 300), hedgeSplitTestPart(1, 300)}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
		assert.ErrorIs(t, res.result.error(), context.DeadlineExceeded)
		close(release)
		synctest.Wait()
		h.Close()
		assert.Zero(t, h.hedgeBuffer.BufferedRecords())
	})
}

func TestHedger_CloseDrainsPendingGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := newMockDirectProducer()
		producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			return hedgeSplitTestResponse(parts), nil
		}
		// The group fits the budget, so it lingers until Close.
		h, _, strategy := newHedgeSplitTestHedger(producer, 2, time.Hour, 4*int32(hedgeSplitTestEstimate(300)), 0, 1)
		out := make(chan hedgerProduceResult, 1)
		go func() {
			out <- h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{hedgeSplitTestPart(0, 300), hedgeSplitTestPart(1, 300)}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
		}()
		synctest.Wait()
		select {
		case <-out:
			t.Fatal("must still wait for the group lingering in the buffer")
		default:
		}
		h.Close()
		synctest.Wait()
		res := <-out
		assert.NoError(t, res.result.error())
		assert.Equal(t, [][]int32{{0, 1}}, carriedPartitions(producer.recordedCalls()))
	})
}

func TestHedger_TwoCallersShareFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := newMockDirectProducer()
		producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			return hedgeSplitTestResponse(parts), nil
		}
		h, _, strategy := newHedgeSplitTestHedger(producer, 2, time.Millisecond, 8*int32(hedgeSplitTestEstimate(300)), 0, 1)
		var wg sync.WaitGroup
		results := make([]hedgerProduceResult, 2)
		for i := range results {
			wg.Go(func() {
				results[i] = h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{hedgeSplitTestPart(0, 300), hedgeSplitTestPart(1, 300)}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
			})
		}
		wg.Wait()
		h.Close()
		for _, r := range results {
			assert.NoError(t, r.result.error())
		}
		assert.Equal(t, [][]int32{{0, 1}}, carriedPartitions(producer.recordedCalls()))
	})
}

func TestHedger_TwoCallersDoNotSplitEachOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := newMockDirectProducer()
		producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			return hedgeSplitTestResponse(parts), nil
		}
		// One group fits; two do not, and neither may straddle a flush.
		h, _, strategy := newHedgeSplitTestHedger(producer, 2, time.Millisecond, 3*int32(hedgeSplitTestEstimate(300)), 0, 1)
		var wg sync.WaitGroup
		results := make([]hedgerProduceResult, 2)
		for i := range results {
			wg.Go(func() {
				results[i] = h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{hedgeSplitTestPart(0, 300), hedgeSplitTestPart(1, 300)}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
			})
		}
		wg.Wait()
		h.Close()
		for _, r := range results {
			assert.NoError(t, r.result.error())
		}
		assert.Equal(t, [][]int32{{0, 1}, {0, 1}}, carriedPartitions(producer.recordedCalls()))
	})
}

func TestHedger_ProduceSyncMetricsAfterOversizedGroupFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := newMockDirectProducer()
		producer.respFn = func(node int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			if node == 1 {
				return nil, context.DeadlineExceeded
			}
			return hedgeSplitTestResponse(parts), nil
		}
		h, m, _ := newHedgeSplitTestHedger(producer, 2, time.Millisecond, 512, 0, 1)
		routed := []routedEncodedTopicPartitionRecords{
			{encodedTopicPartitionRecords: hedgeSplitTestPart(0, 300), nodeID: 1},
			{encodedTopicPartitionRecords: hedgeSplitTestPart(1, 300), nodeID: 1},
		}
		res := h.ProduceSync(context.Background(), 1, routed)
		h.Close()
		require.NoError(t, res.error())
		cnt, sum := histogramCountSum(t, m.produceRequestsAttemptsSuccess.(prometheus.Histogram))
		assert.Equal(t, uint64(1), cnt)
		assert.Equal(t, 2.0, sum)
		assert.Equal(t, 1.0, testutil.ToFloat64(m.hedgeWinsTotal))
		// The oversized group must stay together in one hedge request.
		assert.Equal(t, 1.0, testutil.ToFloat64(m.produceRequestsHedgeTotal))
		// The group is flushed at once under the hedge buffer, not the primary one.
		assertBufferFlushes(t, m, map[bufferKind]map[flushReason]flushObservation{
			bufferHedge: {flushReasonSizeBudgetExceeded: {1, float64(2 * hedgeSplitTestEstimate(300)), 2}},
		})
		fc, _ := histogramCountSum(t, m.produceRequestsAttemptsFailure.(prometheus.Histogram))
		assert.Equal(t, uint64(0), fc)
		assert.Equal(t, 1.0, testutil.ToFloat64(m.hedgeTriggers[hedgeTriggerPrimaryFailure]))
		assert.Equal(t, 1.0, testutil.ToFloat64(m.hedgeTriggerWins[hedgeTriggerPrimaryFailure]))
		assert.Equal(t, 0.0, testutil.ToFloat64(m.hedgeTriggerWins[hedgeTriggerLatency])+testutil.ToFloat64(m.hedgeTriggerWins[hedgeTriggerDemotedProbe]))
		assertAttemptedMatchesCalls(t, m, producer.recordedCalls())
	})
}

// assertAttemptedMatchesCalls checks the attempted record and byte counters
// against what the producer actually received, split into the primary
// (agent 1) and hedge (every other agent) attempts.
func assertAttemptedMatchesCalls(t *testing.T, m *metrics, calls []mockDirectProducerCall) {
	t.Helper()
	var primary, hedge produceRequestStats
	for _, c := range calls {
		var sent produceRequestStats
		for _, p := range c.partitions {
			sent = sent.add(p.encodedStats)
		}
		if c.nodeID == 1 {
			primary = primary.add(sent)
		} else {
			hedge = hedge.add(sent)
		}
	}
	assert.Equal(t, float64(primary.records), testutil.ToFloat64(m.produceAttemptRecords[attemptPrimary]))
	assert.Equal(t, float64(primary.compressedBytes), testutil.ToFloat64(m.produceAttemptBytes[attemptPrimary]))
	assert.Equal(t, float64(hedge.records), testutil.ToFloat64(m.produceAttemptRecords[attemptHedge]))
	assert.Equal(t, float64(hedge.compressedBytes), testutil.ToFloat64(m.produceAttemptBytes[attemptHedge]))
}

// failedRequests sums the Hedger failure counters over every reason.
func failedRequests(m *metrics) float64 {
	var total float64
	for r := range produceFailureReasonCount {
		total += testutil.ToFloat64(m.produceRequestsFailed[r])
	}
	return total
}

// triggerWins sums the hedge-win counters over every trigger.
func triggerWins(m *metrics) float64 {
	var total float64
	for tr := range hedgeTriggerCount {
		total += testutil.ToFloat64(m.hedgeTriggerWins[tr])
	}
	return total
}

func setHedgeSplitTestErrorCode(resp *kmsg.ProduceResponse, code int16) {
	for ti := range resp.Topics {
		for pi := range resp.Topics[ti].Partitions {
			resp.Topics[ti].Partitions[pi].ErrorCode = code
		}
	}
}

func TestHedger_ProduceSyncMetricsTerminalFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := newMockDirectProducer()
		producer.respFn = func(node int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			switch node {
			case 1:
				return nil, context.DeadlineExceeded
			case 2:
				resp := hedgeSplitTestResponse(parts)
				setHedgeSplitTestErrorCode(resp, kerr.TopicAuthorizationFailed.Code)
				return resp, nil
			}
			return hedgeSplitTestResponse(parts), nil
		}
		h, m, _ := newHedgeSplitTestHedger(producer, 3, time.Millisecond, 512, 0, 1)
		routed := []routedEncodedTopicPartitionRecords{
			{encodedTopicPartitionRecords: hedgeSplitTestPart(0, 300), nodeID: 1},
			{encodedTopicPartitionRecords: hedgeSplitTestPart(1, 300), nodeID: 1},
		}
		res := h.ProduceSync(context.Background(), 1, routed)
		h.Close()

		assert.ErrorIs(t, res.error(), kerr.TopicAuthorizationFailed)
		assert.NotContains(t, producer.recordedCallNodeIDs(), int32(3))
		assert.Equal(t, 1.0, testutil.ToFloat64(m.produceRequestsFailed[produceFailureReasonTerminalError]))
		assert.Equal(t, 1.0, failedRequests(m))
		assert.Equal(t, 0.0, testutil.ToFloat64(m.hedgeWinsTotal))
		assert.Equal(t, 0.0, triggerWins(m))
		cnt, _ := histogramCountSum(t, m.produceRequestsAttemptsSuccess.(prometheus.Histogram))
		assert.Equal(t, uint64(0), cnt)
		fc, sum := histogramCountSum(t, m.produceRequestsAttemptsFailure.(prometheus.Histogram))
		assert.Equal(t, uint64(1), fc)
		// Two attempts: the primary, and the fallback wave that hit the terminal error.
		assert.Equal(t, 2.0, sum)
		assertAttemptedMatchesCalls(t, m, producer.recordedCalls())
	})
}

// ownedFailureResponse reports partition 1 as timed out and every other
// partition as successful, so one response carries an owned success and an
// owned failure.
func ownedFailureResponse(parts []encodedTopicPartitionRecords) *kmsg.ProduceResponse {
	codes := map[topicPartition]int16{}
	for _, p := range parts {
		codes[topicPartition{p.topic, p.partition}] = 0
		if p.partition == 1 {
			codes[topicPartition{p.topic, p.partition}] = kerr.RequestTimedOut.Code
		}
	}
	return admissionSplitResponse(codes)
}

func TestHedger_ProduceSyncMetricsOwnedFailureThenSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := newMockDirectProducer()
		producer.respFn = func(node int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			switch node {
			case 1:
				return nil, context.DeadlineExceeded
			case 2:
				return ownedFailureResponse(parts), nil
			}
			return hedgeSplitTestResponse(parts), nil
		}
		h, m, _ := newHedgeSplitTestHedger(producer, 3, time.Millisecond, 512, 0, 1)
		routed := []routedEncodedTopicPartitionRecords{
			{encodedTopicPartitionRecords: hedgeSplitTestPart(0, 300), nodeID: 1},
			{encodedTopicPartitionRecords: hedgeSplitTestPart(1, 300), nodeID: 1},
		}
		res := h.ProduceSync(context.Background(), 1, routed)
		h.Close()

		require.NoError(t, res.error())
		// The owned failure on agent 2 must not count as a win, nor credit its
		// successful partition; the one win is agent 3 completing the group.
		assert.Equal(t, 1.0, testutil.ToFloat64(m.hedgeWinsTotal))
		assert.Equal(t, 1.0, testutil.ToFloat64(m.hedgeTriggerWins[hedgeTriggerPrimaryFailure]))
		assert.Equal(t, 1.0, triggerWins(m))
		assert.Equal(t, 0.0, failedRequests(m))
		cnt, sum := histogramCountSum(t, m.produceRequestsAttemptsSuccess.(prometheus.Histogram))
		assert.Equal(t, uint64(1), cnt)
		// Three attempts: the primary, the fallback with the owned failure, and the
		// fallback that completed the group.
		assert.Equal(t, 3.0, sum)
		fc, _ := histogramCountSum(t, m.produceRequestsAttemptsFailure.(prometheus.Histogram))
		assert.Equal(t, uint64(0), fc)
		// Each fallback wave is one hedge request: the group is never split within a wave.
		assert.Equal(t, 2.0, testutil.ToFloat64(m.produceRequestsHedgeTotal))
		assert.Equal(t, [][]int32{{0, 1}, {0, 1}}, carriedPartitions(producer.recordedCalls()[1:]))
		assertAttemptedMatchesCalls(t, m, producer.recordedCalls())
	})
}

func TestHedger_ProduceSyncMetricsOwnedFailureExhausted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := newMockDirectProducer()
		producer.respFn = func(node int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
			if node == 1 {
				return nil, context.DeadlineExceeded
			}
			return ownedFailureResponse(parts), nil
		}
		h, m, _ := newHedgeSplitTestHedger(producer, 2, time.Millisecond, 512, 0, 1)
		routed := []routedEncodedTopicPartitionRecords{
			{encodedTopicPartitionRecords: hedgeSplitTestPart(0, 300), nodeID: 1},
			{encodedTopicPartitionRecords: hedgeSplitTestPart(1, 300), nodeID: 1},
		}
		res := h.ProduceSync(context.Background(), 1, routed)
		h.Close()

		// Premature success would return no error and count a hedge win.
		assert.ErrorIs(t, res.error(), kgo.ErrRecordTimeout)
		assert.ErrorIs(t, res.error(), kerr.RequestTimedOut)
		assert.Equal(t, 0.0, testutil.ToFloat64(m.hedgeWinsTotal))
		assert.Equal(t, 0.0, triggerWins(m))
		assert.Equal(t, 1.0, testutil.ToFloat64(m.produceRequestsFailed[produceFailureReasonBudgetCap]))
		assert.Equal(t, 1.0, failedRequests(m))
		cnt, _ := histogramCountSum(t, m.produceRequestsAttemptsSuccess.(prometheus.Histogram))
		assert.Equal(t, uint64(0), cnt)
		fc, sum := histogramCountSum(t, m.produceRequestsAttemptsFailure.(prometheus.Histogram))
		assert.Equal(t, uint64(1), fc)
		assert.Equal(t, 2.0, sum)
		assertAttemptedMatchesCalls(t, m, producer.recordedCalls())
	})
}

// requestValueSizes returns, per recorded call, the sorted value sizes of every
// record it carried, so a request's membership is read from record contents.
func requestValueSizes(calls []mockDirectProducerCall) [][]int {
	out := make([][]int, len(calls))
	for i, c := range calls {
		for _, p := range c.partitions {
			for _, r := range decodeBatch(p.encoded) {
				out[i] = append(out[i], len(r.Value))
			}
		}
		slices.Sort(out[i])
	}
	return out
}

func TestHedger_AdmissionGroupLayout(t *testing.T) {
	makePart := func(p int32, n int) encodedTopicPartitionRecords {
		return newEncodedTopicPartitionRecords("t", p, []*kgo.Record{{Value: make([]byte, n), Timestamp: time.UnixMilli(1000)}})
	}
	tests := []struct {
		name    string
		budget  int32
		prefill map[int32]int // partition -> value size, added to the hedge buffer first
		group   map[int32]int
		want    [][]int
	}{
		{
			name: "prefill is flushed before a group that does not fit beside it", budget: 512,
			prefill: map[int32]int{2: 180}, group: map[int32]int{0: 150, 1: 150},
			want: [][]int{{180}, {150, 150}},
		},
		{
			name: "another caller's same-key entries are flushed without the group", budget: 700,
			prefill: map[int32]int{0: foreignRecordSize, 1: foreignRecordSize}, group: map[int32]int{0: 150, 1: 150},
			want: [][]int{{foreignRecordSize, foreignRecordSize}, {150, 150}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				producer := newMockDirectProducer()
				producer.respFn = func(_ int32, parts []encodedTopicPartitionRecords) (*kmsg.ProduceResponse, error) {
					return hedgeSplitTestResponse(parts), nil
				}
				strategy := &mockPartitionAssignmentStrategy{candidates: map[partitionKey][]Agent{
					{"t", 0}: healthyAgents(1, 2), {"t", 1}: healthyAgents(1, 2),
				}}
				h := NewHedger(producer, NewAverageAgentStatsTracker(), strategy, HealthCheckConfig{}, HedgerConfig{MaxHedgeAgents: 2}, time.Millisecond, tc.budget, newMetrics(prometheus.NewRegistry()), nil)
				for _, p := range []int32{0, 1, 2} {
					n, ok := tc.prefill[p]
					if !ok {
						continue
					}
					h.hedgeBuffer.Add(context.Background(), promised[routedEncodedTopicPartitionRecords]{
						item: routedEncodedTopicPartitionRecords{encodedTopicPartitionRecords: makePart(p, n), nodeID: 2},
						done: func(ProduceResult) {},
					})
				}
				res := h.runHedgingAttempts(context.Background(), 1, []encodedTopicPartitionRecords{makePart(0, tc.group[0]), makePart(1, tc.group[1])}, newHedgerCandidates(strategy, 2), hedgeTriggerPrimaryFailure)
				h.Close()
				assert.NoError(t, res.result.error())
				assert.Equal(t, tc.want, requestValueSizes(producer.recordedCalls()))
			})
		})
	}
}
