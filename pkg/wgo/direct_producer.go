package wgo

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// abandonedDrainGrace bounds how long an abandoned attempt may drain before
// resetting epochCtx.
const abandonedDrainGrace = 3 * time.Second

var errProduceConnRetired = errors.New("warpstream produce connection retired by reset")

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
	// conns retires an agent's produce connections on reset. It outlives
	// gates, which retainAgents can replace while their connections live on.
	conns *connTracker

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

// newKafkaDirectProducer returns a KafkaDirectProducer backed by client, whose
// dialer and hooks must include conns (nil only in tests that never reset).
// topicID resolves a topic name to its Kafka UUID at request-build time.
func newKafkaDirectProducer(client *kgo.Client, conns *connTracker, topicID func(string) ([16]byte, bool), version int16, cfg KafkaDirectProducerConfig, m *metrics) *KafkaDirectProducer {
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &KafkaDirectProducer{
		client:      client,
		conns:       conns,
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
	attemptCtx, cancel := context.WithTimeout(epochCtx, s.cfg.ProduceRequestTimeout+s.cfg.ProduceRequestTimeoutOverhead)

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
	if g, ok := s.gates.Load(nodeID); ok {
		return g.(*agentGate)
	}
	// A gate recreated after retainAgents starts closed while a connection a
	// previous gate retired is still settling.
	g := &agentGate{parent: s.closeCtx, node: nodeID, conns: s.conns}
	settling := s.conns.unsettled(nodeID) != nil
	if settling {
		g.resetDone = make(chan struct{})
		g.busy.Store(true)
	}
	v, loaded := s.gates.LoadOrStore(nodeID, g)
	if !loaded && settling {
		g.mu.Lock()
		g.maybeReopenLocked()
		g.mu.Unlock()
	}
	return v.(*agentGate)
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
	node          int32
	conns         *connTracker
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
	settling      bool
}

type gateTicket struct {
	abandoned bool
	finished  bool
	drainAt   time.Time
}

func (g *agentGate) isBusy() bool { return g.busy.Load() }

func (g *agentGate) enter(ctx context.Context) (context.Context, *gateTicket, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		g.mu.Lock()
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
		g.resetDone = make(chan struct{})
		// Retire before reopening: franz-go writes an agent's requests one at
		// a time, so anything admitted after this is written after the reset
		// epoch's attempts and lands on a new connection.
		g.conns.retire(g.node)
	}
}

// maybeReopenLocked reopens admission once the reset epoch has drained.
func (g *agentGate) maybeReopenLocked() {
	if g.resetDone == nil || g.live > 0 || len(g.abandoned) > 0 || g.settling {
		return
	}
	// franz-go parks a request for SASL re-authentication, before writing it,
	// while a response is unread; it fails parked requests if the connection
	// then dies. So wait, with no time cap, until each retired SASL produce
	// connection has read every response, after which a cancel no longer
	// kills it, or has closed. That is bounded: no produce is written to a
	// retired connection, and franz-go reads each response under a deadline
	// and kills the connection when one passes. Waiting callers are bounded by
	// their own contexts, and the Hedger prefers other agents meanwhile.
	if busy := g.conns.unsettled(g.node); busy != nil {
		g.settling = true
		go func() {
			<-busy
			g.mu.Lock()
			g.settling = false
			g.maybeReopenLocked()
			g.mu.Unlock()
		}()
		return
	}
	close(g.resetDone)
	g.resetDone = nil
	g.busy.Store(false)
	g.stopDrainTimerLocked()
}

// connTracker retires an agent's produce connections when its gate resets.
// It wraps every connection franz-go dials and learns each one's agent from
// OnBrokerConnect, which franz-go runs before using the connection. A reset
// bumps the agent's generation; a produce request written to a connection
// from an earlier generation then fails before sending a byte, so franz-go
// kills the connection and retries the request once on a new one. Other
// requests, such as SASL re-authentication, still use the old connection.
type connTracker struct {
	gens  sync.Map // NodeID -> *atomic.Uint64
	conns sync.Map // *retirableConn -> struct{}, while open
}

func (t *connTracker) gen(node int32) *atomic.Uint64 {
	g, _ := t.gens.LoadOrStore(node, new(atomic.Uint64))
	return g.(*atomic.Uint64)
}

func (t *connTracker) retire(node int32) {
	if t != nil {
		t.gen(node).Add(1)
	}
}

// unsettled returns a channel that closes when a retired SASL produce
// connection to node, with a response unread, reads it or closes; nil if none.
func (t *connTracker) unsettled(node int32) <-chan struct{} {
	if t == nil {
		return nil
	}
	cur := t.gen(node).Load()
	var busy <-chan struct{}
	t.conns.Range(func(k, _ any) bool {
		c := k.(*retirableConn)
		c.mu.Lock()
		if c.node == node && c.connGen != cur && c.produced && c.sasl && c.idle != nil {
			busy = c.idle
		}
		c.mu.Unlock()
		return busy == nil
	})
	return busy
}

func (t *connTracker) dialer(dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, host string) (net.Conn, error) {
		conn, err := dial(ctx, network, host)
		if err != nil {
			return conn, err
		}
		return &retirableConn{Conn: conn, tracker: t}, nil
	}
}

func (t *connTracker) OnBrokerConnect(meta kgo.BrokerMetadata, _ time.Duration, conn net.Conn, err error) {
	if c, ok := conn.(*retirableConn); ok && err == nil {
		gen := t.gen(meta.NodeID)
		c.mu.Lock()
		c.node, c.connGen = meta.NodeID, gen.Load()
		c.gen = gen
		c.mu.Unlock()
		t.conns.Store(c, struct{}{})
	}
}

// retirableConn is a connection a reset can retire for produce requests. It
// counts the responses still unread for the requests written to it.
type retirableConn struct {
	net.Conn
	tracker *connTracker

	mu       sync.Mutex
	gen      *atomic.Uint64
	node     int32
	connGen  uint64
	produced bool
	sasl     bool
	unread   int
	idle     chan struct{} // closed when unread drops to zero or the conn closes

	// Response framing, touched only by the connection's single reader.
	hdr  [4]byte
	hdrN int
	body int
}

func (c *retirableConn) Write(b []byte) (int, error) {
	// franz-go writes each request whole: a 4-byte size, then the API key.
	c.mu.Lock()
	if len(b) >= 6 {
		switch key := int16(binary.BigEndian.Uint16(b[4:])); key {
		case int16(kmsg.Produce):
			if c.gen != nil && c.gen.Load() != c.connGen {
				c.mu.Unlock()
				return 0, errProduceConnRetired
			}
			c.produced = true
		case int16(kmsg.SASLHandshake), int16(kmsg.SASLAuthenticate):
			c.sasl = true
		}
	}
	if c.unread++; c.idle == nil {
		c.idle = make(chan struct{})
	}
	c.mu.Unlock()
	return c.Conn.Write(b)
}

func (c *retirableConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if read := c.frames(b[:n]); read > 0 {
		c.mu.Lock()
		if c.unread -= read; c.unread <= 0 {
			c.unread = 0
			c.settleLocked()
		}
		c.mu.Unlock()
	}
	return n, err
}

// frames consumes p and returns how many responses it completes.
func (c *retirableConn) frames(p []byte) (read int) {
	for len(p) > 0 {
		if c.hdrN < len(c.hdr) {
			k := copy(c.hdr[c.hdrN:], p)
			c.hdrN, p = c.hdrN+k, p[k:]
			if c.hdrN < len(c.hdr) {
				return read
			}
			c.body = int(binary.BigEndian.Uint32(c.hdr[:]))
		}
		k := min(len(p), c.body)
		c.body, p = c.body-k, p[k:]
		if c.body == 0 {
			c.hdrN = 0
			read++
		}
	}
	return read
}

func (c *retirableConn) Close() error {
	c.tracker.conns.Delete(c)
	c.mu.Lock()
	c.settleLocked()
	c.mu.Unlock()
	return c.Conn.Close()
}

func (c *retirableConn) settleLocked() {
	if c.idle != nil {
		close(c.idle)
		c.idle = nil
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
