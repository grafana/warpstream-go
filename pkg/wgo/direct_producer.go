package wgo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	// abandonedDrainGrace bounds how long an abandoned attempt may drain before
	// resetting epochCtx.
	abandonedDrainGrace = 3 * time.Second

	// resetDisconnectWait bounds how long a reset gate waits for franz-go to
	// tear down the reset connection before reopening admission anyway.
	resetDisconnectWait = 500 * time.Millisecond
)

var (
	// errResetUnconfirmed fails attempts that waited on a reset of an unknown
	// produce connection whose cap expired before any disconnect. It is a
	// retriable wire error, so the Hedger moves them to another agent.
	errResetUnconfirmed = &wireError{err: errors.New("warpstream agent connection reset not confirmed")}

	errProduceConnRetired = errors.New("warpstream produce connection retired by reset")
)

// DirectProducer produces pre-encoded partitions to a specific Warpstream agent
// by its Kafka NodeID. Implementations must be safe for concurrent use. The wire
// request is assembled at the lowest layer (KafkaDirectProducer) from the
// already-encoded batches; upper layers just shuffle partition groups around.
//
// The signature takes bare encodedTopicPartitionRecords (without nodeID, done,
// or nodeState) so the "which agent does this batch go to" decision lives
// in exactly one place — the target parameter — and the function cannot
// be called with a mismatched per-partition nodeID. target is an Agent rather
// than a bare NodeID so routing-time State travels with the attempt; State is
// not sent on the wire.
type DirectProducer interface {
	ProduceSync(ctx context.Context, target Agent, partitions []encodedTopicPartitionRecords) ProduceResult
}

// KafkaDirectProducerConfig holds the per-request timings for
// KafkaDirectProducer.
type KafkaDirectProducerConfig struct {
	// ProduceRequestTimeout is the agent-side deadline written into
	// ProduceRequest.TimeoutMillis. The agent replies with REQUEST_TIMED_OUT
	// after this much wall-clock without committing.
	ProduceRequestTimeout time.Duration

	// ProduceRequestTimeoutOverhead is added on top of ProduceRequestTimeout
	// to compute the client-side ctx deadline. Always strictly greater than zero
	// so the client never kills a connection while the agent is still legitimately
	// working.
	ProduceRequestTimeoutOverhead time.Duration
}

// Validate returns an error if the config is invalid.
func (c *KafkaDirectProducerConfig) Validate() error {
	if c.ProduceRequestTimeout <= 0 {
		return errors.New("produce request timeout must be positive")
	}
	if c.ProduceRequestTimeoutOverhead <= 0 {
		return errors.New("produce request timeout overhead must be positive")
	}
	return nil
}

// KafkaDirectProducer implements DirectProducer using kgo.Client. Wire request
// assembly and per-request timing are enforced here, not at a higher layer.
//
// This is the only type in this package that depends on kgo.Client directly.
type KafkaDirectProducer struct {
	client  *kgo.Client
	topicID func(string) ([16]byte, bool)
	version int16
	cfg     KafkaDirectProducerConfig
	metrics *metrics

	// gates holds a *agentGate per agent NodeID.
	gates sync.Map

	closeMu     sync.RWMutex
	closed      bool
	closeCtx    context.Context
	closeCancel context.CancelFunc
	wg          sync.WaitGroup

	// onProduceResponse is a generic post-response hook invoked after
	// broker.Request returns and before the response is propagated up
	// the chain. The hook receives the per-attempt ctx, the response (may
	// be nil on transport error) and the error. Used by tests to inject
	// behavior such as artificial latency. Production code leaves it nil.
	onProduceResponse func(ctx context.Context, nodeID int32, resp *kmsg.ProduceResponse, err error)
}

// NewKafkaDirectProducer returns a KafkaDirectProducer backed by client.
// topicID resolves a topic name to its Kafka UUID at request-build time.
func NewKafkaDirectProducer(client *kgo.Client, topicID func(string) ([16]byte, bool), version int16, cfg KafkaDirectProducerConfig, m *metrics) *KafkaDirectProducer {
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &KafkaDirectProducer{
		client:      client,
		topicID:     topicID,
		version:     version,
		cfg:         cfg,
		metrics:     m,
		closeCtx:    closeCtx,
		closeCancel: closeCancel,
	}
}

// ProduceSync implements DirectProducer.
func (s *KafkaDirectProducer) ProduceSync(ctx context.Context, target Agent, partitions []encodedTopicPartitionRecords) (retResult ProduceResult) {
	req, reqStats, err := buildMultiTopicProduceRequestFromEncoded(s.version, s.topicID, partitions)
	if err != nil {
		return ProduceResult{err: err}
	}
	req.SetTimeout(int32(s.cfg.ProduceRequestTimeout.Milliseconds()))

	gate := s.gate(target.NodeID)
	epochCtx, ticket, err := gate.enter(ctx)
	if err != nil {
		return ProduceResult{err: err}
	}

	// Keep the per-attempt deadline on the wire so a genuinely stuck head
	// cannot hold the gate past ProduceRequestTimeout+Overhead; caller cancels
	// detach instead and drain within the bounded grace before resetting.
	attemptCtx, cancel := context.WithTimeout(context.WithValue(epochCtx, produceDialKey{}, gate), s.cfg.ProduceRequestTimeout+s.cfg.ProduceRequestTimeoutOverhead)

	agentState := agentStateLabel(target.State)
	s.metrics.produceDirectRequestsTotal.WithLabelValues(agentState).Inc()

	// Observe per-attempt latency and the failure reason at the single exit.
	// Classify via the returned ProduceResult, not the transport error, so a
	// response carrying a per-partition error code (with no transport error)
	// is counted as a failure.
	reqStart := time.Now()
	defer func() {
		latencySeconds := time.Since(reqStart).Seconds()
		if retResult.succeeded() {
			s.metrics.produceDirectRequestLatencySuccess.Observe(latencySeconds)

			// Producer-state counters: count the request's batches once, only
			// when the whole request is acked. The request is all-or-nothing
			// (see produceResultAccumulator), so a failed attempt counts
			// nothing and is retried; this mirrors franz-go, which counts each
			// batch once on success.
			s.metrics.produceWireRecordsTotal.Add(float64(reqStats.records))
			s.metrics.produceWireBatchesTotal.Add(float64(reqStats.batches))
			s.metrics.produceWireBytesTotal.Add(float64(reqStats.uncompressedBytes))
			s.metrics.produceWireCompressedBytesTotal.Add(float64(reqStats.compressedBytes))
		} else {
			reason := getProduceResultErr(retResult.error()).reason
			s.metrics.produceDirectRequestLatencyFailure.WithLabelValues(reason).Observe(latencySeconds)
			s.metrics.produceDirectRequestsFailedTotal.WithLabelValues(reason, agentState).Inc()
		}
	}()

	// Buffered so an abandoned request's goroutine never blocks on send.
	done := make(chan ProduceResult, 1)
	if !s.tryAddWorker() {
		cancel()
		gate.finish(ticket)
		return ProduceResult{err: &wireError{err: kgo.ErrClientClosed}}
	}
	go func() {
		defer s.wg.Done()
		defer cancel()
		res := s.request(attemptCtx, target, req)
		if errors.Is(res.err, context.Canceled) && errors.Is(context.Cause(epochCtx), context.DeadlineExceeded) {
			res.err = context.DeadlineExceeded
		}
		gate.finish(ticket)
		done <- res
	}()

	select {
	case res := <-done:
		return res
	case <-ctx.Done():
		gate.abandon(ticket, min(abandonedDrainGrace, s.cfg.ProduceRequestTimeout))
		return ProduceResult{err: ctx.Err()}
	}
}

func (s *KafkaDirectProducer) gate(nodeID int32) *agentGate {
	g, _ := s.gates.LoadOrStore(nodeID, &agentGate{parent: s.closeCtx})
	return g.(*agentGate)
}

func (s *KafkaDirectProducer) abandonedInFlight(nodeID int32) bool {
	g, ok := s.gates.Load(nodeID)
	return ok && g.(*agentGate).isBusy()
}

func (s *KafkaDirectProducer) tryAddWorker() bool {
	s.closeMu.RLock()
	defer s.closeMu.RUnlock()
	if s.closed {
		return false
	}
	s.wg.Add(1)
	return true
}

func (s *KafkaDirectProducer) retainAgents(currentAgents []int32) {
	current := make(map[int32]struct{}, len(currentAgents))
	for _, id := range currentAgents {
		current[id] = struct{}{}
	}
	s.gates.Range(func(k, _ any) bool {
		id := k.(int32)
		if _, ok := current[id]; !ok {
			if v, ok := s.gates.LoadAndDelete(id); ok {
				v.(*agentGate).retire()
			}
		}
		return true
	})
}

// close cancels any abandoned wire requests and waits for their goroutines to
// exit so none outlive WarpstreamClient.Close.
func (s *KafkaDirectProducer) close() {
	s.closeMu.Lock()
	s.closed = true
	s.closeCancel()
	s.closeMu.Unlock()
	s.wg.Wait()
	s.gates.Range(func(_, v any) bool {
		g := v.(*agentGate)
		g.mu.Lock()
		g.stopDrainTimerLocked()
		g.mu.Unlock()
		return true
	})
}

// agentGate coordinates attempts sharing one agent's franz-go produce
// connection. Caller cancels abandon an attempt instead of tearing down the
// shared connection so live siblings keep running and healthy sockets stay
// open. New attempts keep pipelining on the live epoch while abandoned attempts
// drain; only when an abandoned attempt outlives its bounded drain grace does
// the gate reset epochCtx and pause admissions until the reset epoch unwinds.
type agentGate struct {
	parent        context.Context
	busy          atomic.Bool
	mu            sync.Mutex
	retired       bool
	live          int
	abandoned     []*gateTicket
	epochCtx      context.Context
	reset         context.CancelCauseFunc
	drainTimer    *time.Timer
	drainDeadline time.Time
	drainGen      uint64
	resetDone     chan struct{}
	// produceConn is the agent's live produce connection, recorded by
	// produceConnDialer and cleared once franz-go reports it torn down.
	// A reset retires produceConn, so no later request is written to it. When
	// this gate never saw its produce connection dialed, resetAny instead holds
	// the gate closed until any connection to the agent is torn down; if
	// reopenTimer expires first, the attempts that waited fail retriably and
	// admission reopens.
	produceConn *retirableConn
	resetAny    bool
	reopenTimer *time.Timer
	// expiredReset is the resetDone of the latest reset whose cap expired with
	// the teardown unconfirmed; attempts that waited on it fail.
	expiredReset chan struct{}
}

type gateTicket struct {
	abandoned bool
	finished  bool
	drainAt   time.Time
}

func (g *agentGate) isBusy() bool { return g.busy.Load() }

func (g *agentGate) enter(ctx context.Context) (context.Context, *gateTicket, error) {
	var waited chan struct{}
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		g.mu.Lock()
		if waited != nil && waited == g.expiredReset {
			g.mu.Unlock()
			return nil, nil, errResetUnconfirmed
		}
		wait := g.resetDone
		if wait == nil {
			if g.epochCtx == nil {
				parent := g.parent
				if parent == nil {
					parent = context.Background()
				}
				g.epochCtx, g.reset = context.WithCancelCause(parent)
			}
			g.live++
			epochCtx := g.epochCtx
			g.mu.Unlock()
			return epochCtx, &gateTicket{}, nil
		}
		g.mu.Unlock()

		waited = wait
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

func (g *agentGate) abandon(t *gateTicket, drainAfter time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if t.finished || t.abandoned {
		return
	}
	t.abandoned = true
	t.drainAt = time.Now().Add(drainAfter)
	g.live--
	g.abandoned = append(g.abandoned, t)
	g.busy.Store(true)
	g.rearmDrainTimerLocked()
}

func (g *agentGate) rearmDrainTimerLocked() {
	if g.epochCtx == nil || g.epochCtx.Err() != nil || len(g.abandoned) == 0 {
		g.stopDrainTimerLocked()
		return
	}
	earliest := g.abandoned[0].drainAt
	for _, t := range g.abandoned[1:] {
		if t.drainAt.Before(earliest) {
			earliest = t.drainAt
		}
	}
	if g.drainTimer != nil && g.drainDeadline.Equal(earliest) {
		return
	}
	after := time.Until(earliest)
	if after <= 0 {
		g.resetLocked()
		return
	}
	g.stopDrainTimerLocked()
	g.drainDeadline = earliest
	gen := g.drainGen
	g.drainTimer = time.AfterFunc(after, func() {
		g.onDrainTimer(gen)
	})
}

func (g *agentGate) onDrainTimer(gen uint64) {
	g.mu.Lock()
	if g.drainGen == gen && g.epochCtx != nil && len(g.abandoned) > 0 {
		g.resetLocked()
	}
	g.mu.Unlock()
}

func (g *agentGate) finish(t *gateTicket) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if t.finished {
		return
	}
	t.finished = true
	if t.abandoned {
		for i, a := range g.abandoned {
			if a == t {
				last := len(g.abandoned) - 1
				g.abandoned[i] = g.abandoned[last]
				g.abandoned[last] = nil
				g.abandoned = g.abandoned[:last]
				break
			}
		}
	} else {
		g.live--
	}
	if g.resetDone != nil {
		g.maybeReopenLocked()
		return
	}
	if len(g.abandoned) == 0 {
		g.busy.Store(false)
		g.stopDrainTimerLocked()
		if g.retired && g.live == 0 {
			g.cancelEpochLocked()
		}
		return
	}
	g.rearmDrainTimerLocked()
}

func (g *agentGate) retire() {
	g.mu.Lock()
	g.retired = true
	if g.live == 0 && len(g.abandoned) == 0 {
		g.stopDrainTimerLocked()
		g.cancelEpochLocked()
	}
	g.mu.Unlock()
}

func (g *agentGate) cancelEpochLocked() {
	if g.reset != nil {
		g.reset(context.Canceled)
		g.epochCtx, g.reset = nil, nil
	}
}

func (g *agentGate) stopDrainTimerLocked() {
	g.drainGen++
	if g.drainTimer != nil {
		g.drainTimer.Stop()
		g.drainTimer = nil
	}
	g.drainDeadline = time.Time{}
}

func (g *agentGate) resetLocked() {
	g.stopDrainTimerLocked()
	if g.reset != nil {
		g.reset(context.DeadlineExceeded)
		g.epochCtx, g.reset = nil, nil
	}
	if g.resetDone == nil && (g.live > 0 || len(g.abandoned) > 0) {
		done := make(chan struct{})
		g.resetDone = done
		if g.produceConn != nil {
			g.produceConn.retired.Store(true)
			return
		}
		g.resetAny = true
		g.reopenTimer = time.AfterFunc(resetDisconnectWait, func() {
			g.mu.Lock()
			if g.resetDone == done && g.resetAny {
				g.expiredReset = done
				g.resetAny = false
				g.maybeReopenLocked()
			}
			g.mu.Unlock()
		})
	}
}

// disconnected records that franz-go tore down conn, a connection to this agent.
func (g *agentGate) disconnected(conn net.Conn) {
	g.mu.Lock()
	if g.produceConn != nil && conn == net.Conn(g.produceConn) {
		g.produceConn = nil
	}
	if g.resetAny {
		g.resetAny = false
		g.maybeReopenLocked()
	}
	g.mu.Unlock()
}

type produceDialKey struct{}

// produceConnDialer wraps dial so connections franz-go opens for a direct
// produce attempt, whose ctx carries the agent's gate, are recorded on it.
func produceConnDialer(dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, host string) (net.Conn, error) {
		conn, err := dial(ctx, network, host)
		g, ok := ctx.Value(produceDialKey{}).(*agentGate)
		if !ok || err != nil {
			return conn, err
		}
		rc := &retirableConn{Conn: conn}
		g.mu.Lock()
		g.produceConn = rc
		g.mu.Unlock()
		return rc, nil
	}
}

// retirableConn is a produce connection a reset can retire. Once retired,
// every write fails before sending a byte, so franz-go kills the connection
// and retries the request once on a new one; nothing admitted after a reset
// rides a connection that may still be tearing down.
type retirableConn struct {
	net.Conn
	retired atomic.Bool
}

func (c *retirableConn) Write(b []byte) (int, error) {
	if c.retired.Load() {
		return 0, errProduceConnRetired
	}
	return c.Conn.Write(b)
}

// maybeReopenLocked reopens admission once the reset epoch has drained and its
// connection is gone.
func (g *agentGate) maybeReopenLocked() {
	if g.resetDone == nil || g.live > 0 || len(g.abandoned) > 0 || g.resetAny {
		return
	}
	if g.reopenTimer != nil {
		g.reopenTimer.Stop()
		g.reopenTimer = nil
	}
	close(g.resetDone)
	g.resetDone = nil
	g.busy.Store(false)
	g.stopDrainTimerLocked()
}

// gateDisconnectHook forwards franz-go connection teardowns to the producer's
// agent gates. It is installed on the kgo.Client before the producer exists.
type gateDisconnectHook struct {
	producer atomic.Pointer[KafkaDirectProducer]
}

func (h *gateDisconnectHook) OnBrokerDisconnect(meta kgo.BrokerMetadata, conn net.Conn) {
	if p := h.producer.Load(); p != nil {
		if g, ok := p.gates.Load(meta.NodeID); ok {
			g.(*agentGate).disconnected(conn)
		}
	}
}

// request sends req to target; attemptCtx bounds only the wire round trip.
func (s *KafkaDirectProducer) request(attemptCtx context.Context, target Agent, req *kmsg.ProduceRequest) ProduceResult {
	// Uses Broker.Request (not RetriableRequest) so franz-go's internal retry
	// loop stays out of the way: retries are owned by the caller.
	resp, err := s.client.Broker(int(target.NodeID)).Request(attemptCtx, req)

	// Decode the response up front so the hook always observes the same
	// typed value the caller would see.
	var pr *kmsg.ProduceResponse
	if err == nil {
		var ok bool
		pr, ok = resp.(*kmsg.ProduceResponse)
		if !ok {
			return ProduceResult{err: fmt.Errorf("unexpected response type %T", resp)}
		}
	}

	if s.onProduceResponse != nil {
		s.onProduceResponse(attemptCtx, target.NodeID, pr, err)
		// The hook may have slept past the attempt deadline.
		if ctxErr := attemptCtx.Err(); ctxErr != nil {
			return ProduceResult{err: ctxErr}
		}
	}

	// Wrap so classification can tell this from a request we failed to build.
	if err != nil {
		return ProduceResult{err: &wireError{err: err}}
	}
	return ProduceResult{resp: pr}
}
