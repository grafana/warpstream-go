package main

import (
	"context"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/twmb/franz-go/pkg/kgo"
	"hegel.dev/go/hegel"
)

const maxSyncInFlight = 8

// produceReturnBound bounds a Produce call, which only routes and buffers. It
// is far above the time that takes, to absorb thread pauses and CPU modulation.
const produceReturnBound = 3 * time.Second

// machine is the hegel state machine. Its fields outlive one test case: the
// whole timeline is one unbounded test case.
type machine struct {
	m     *model
	ctl   *controller
	seeds []string

	cur          atomic.Pointer[clientHandle]
	gen          atomic.Int64
	syncInFlight atomic.Int64
	ending       atomic.Bool

	// restartMu is held from a restart's start until its new client is
	// current, so the eventually never sees a swap partway through.
	restartMu sync.Mutex

	mu          sync.Mutex
	lastRestart time.Time
	lastMeta    time.Time
	closing     map[int]closeWatch
	eventually  sync.Once

	eventuallyDisabled bool
}

func (mc *machine) client() *clientHandle { return mc.cur.Load() }

type ctxMode int

const (
	ctxBackground ctxMode = iota
	ctxCancelLater
	ctxPreCanceled
)

func drawCtx(tc hegel.TestCase) (context.Context, ctxMode) {
	switch r := hegel.Draw(tc, hegel.Integers(0, 99)); {
	case r < 88:
		return context.Background(), ctxBackground
	case r < 96:
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(time.Duration(hegel.Draw(tc, hegel.Integers(0, 3000)))*time.Millisecond, cancel)
		return ctx, ctxCancelLater
	default:
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx, ctxPreCanceled
	}
}

// RuleProduce produces one record, or sometimes a burst, through Produce.
func (mc *machine) RuleProduce(tc hegel.TestCase) {
	if mc.ending.Load() || mc.m.full() {
		return
	}
	h := mc.client()
	n := 1
	if hegel.Draw(tc, hegel.WeightedBooleans(0.2)) {
		n = hegel.Draw(tc, hegel.Integers(2, 50))
	}
	for range n {
		o := mc.newRecord(tc, h, "produce")
		ctx, mode := drawCtx(tc)
		o.preCanceled = mode == ctxPreCanceled
		o.cancelable = mode == ctxCancelLater
		o.sentAt = time.Now()
		mc.m.register(o)
		h.c.Produce(ctx, o.rec, func(r *kgo.Record, err error) { mc.m.complete(o, r, err) })
		took := time.Since(o.sentAt)
		mc.m.markReturned(o)
		assert.Always(took < produceReturnBound, "Produce returns without waiting on the network", map[string]any{
			"id": o.spec.ID, "client": h.gen, "took_ms": took.Milliseconds(),
		})
	}
}

// RuleProduceSync produces a batch through ProduceSync on a background
// goroutine, since it blocks until every record resolves.
func (mc *machine) RuleProduceSync(tc hegel.TestCase) {
	if mc.ending.Load() || mc.m.full() || mc.syncInFlight.Load() >= maxSyncInFlight {
		return
	}
	h := mc.client()
	n := hegel.Draw(tc, hegel.Integers(1, 24))
	ops := make([]*op, 0, n+1)
	for range n {
		ops = append(ops, mc.newRecord(tc, h, "sync"))
	}
	// A repeated pointer shares one outcome. Hooks would inject their header
	// twice into it, so only clients without hooks get one.
	if !h.cfg.hooks && hegel.Draw(tc, hegel.WeightedBooleans(0.1)) {
		dup := ops[hegel.Draw(tc, hegel.Integers(0, n-1))]
		dup.copies = 2
		ops = append(ops, dup)
	}
	ctx, mode := drawCtx(tc)
	records := make([]*kgo.Record, len(ops))
	now := time.Now()
	for i, o := range ops {
		records[i] = o.rec
		if i < n {
			o.preCanceled = mode == ctxPreCanceled
			o.cancelable = mode == ctxCancelLater
			o.sentAt = now
			mc.m.register(o)
		}
	}
	mc.syncInFlight.Add(1)
	go func() {
		defer mc.syncInFlight.Add(-1)
		results := h.c.ProduceSync(ctx, records)
		inOrder := len(results) == len(records)
		for i := 0; inOrder && i < len(records); i++ {
			inOrder = results[i].Record == records[i]
		}
		assert.Always(inOrder, "ProduceSync returns one result per record, in input order", map[string]any{
			"records": len(records), "results": len(results), "client": h.gen,
		})
		if !inOrder {
			return
		}
		failures := 0
		for i := range n {
			if results[i].Err != nil {
				failures++
			}
			mc.m.complete(ops[i], results[i].Record, results[i].Err)
		}
		for i := n; i < len(ops); i++ {
			first := 0
			for ops[first] != ops[i] {
				first++
			}
			assert.Always(errString(results[i].Err) == errString(results[first].Err), "a record repeated in one ProduceSync gets one outcome", map[string]any{
				"err_first": errString(results[first].Err), "err_repeat": errString(results[i].Err),
			})
		}
		if failures > 0 && failures < n {
			assert.Sometimes(true, "a ProduceSync has both acknowledged and failed records", nil)
		}
	}()
}

// RuleWait lets time pass, so linger, hedge and refresh timers fire between
// actions.
func (mc *machine) RuleWait(tc hegel.TestCase) {
	time.Sleep(time.Duration(hegel.Draw(tc, hegel.Integers(1, 400))) * time.Millisecond)
}

// RuleAgentBehaviour changes how one agent answers produce requests.
func (mc *machine) RuleAgentBehaviour(tc hegel.TestCase) {
	if mc.ending.Load() || !hegel.Draw(tc, hegel.WeightedBooleans(0.25)) {
		return
	}
	agent := mc.ctl.agents[hegel.Draw(tc, hegel.Integers(0, len(mc.ctl.agents)-1))]
	mc.ctl.setBehaviour(agent, drawBehaviour(tc))
}

// RuleHealAgents makes every agent healthy again.
func (mc *machine) RuleHealAgents(tc hegel.TestCase) {
	if mc.ending.Load() || !hegel.Draw(tc, hegel.WeightedBooleans(0.1)) {
		return
	}
	mc.ctl.healAgents()
}

// RuleMetadata changes what Metadata reports: membership, leaders, partition
// counts and topic errors.
func (mc *machine) RuleMetadata(tc hegel.TestCase) {
	if mc.ending.Load() || !hegel.Draw(tc, hegel.WeightedBooleans(0.2)) {
		return
	}
	mc.mu.Lock()
	if time.Since(mc.lastMeta) < 500*time.Millisecond {
		mc.mu.Unlock()
		return
	}
	mc.lastMeta = time.Now()
	mc.mu.Unlock()
	mc.ctl.changeMetadata(tc)
}

func drawDurationMs(tc hegel.TestCase, lo, hi int) time.Duration {
	return time.Duration(hegel.Draw(tc, hegel.Integers(lo, hi))) * time.Millisecond
}

func drawConfig(tc hegel.TestCase) clientConfig {
	c := clientConfig{
		linger:            hegel.Draw(tc, hegel.SampledFrom([]time.Duration{0, time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond, 200 * time.Millisecond})),
		batchMaxBytes:     hegel.Draw(tc, hegel.SampledFrom([]int32{1024, 4096, 16 * 1024, 64 * 1024, 256 * 1024})),
		writeTimeout:      drawDurationMs(tc, 1000, 8000),
		dialTimeout:       drawDurationMs(tc, 100, 2000),
		minHedgeDelay:     hegel.Draw(tc, hegel.SampledFrom([]time.Duration{0, 10 * time.Millisecond, 100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second})),
		maxHedgeAgents:    hegel.Draw(tc, hegel.Integers(1, 5)),
		slowMultiplier:    hegel.Draw(tc, hegel.Floats[float64]().Min(1).Max(4)),
		maxSlowFraction:   hegel.Draw(tc, hegel.Floats[float64]().Min(0.1).Max(1)),
		faultyThreshold:   hegel.Draw(tc, hegel.Floats[float64]().Min(0.01).Max(0.9)),
		maxFaultyFraction: hegel.Draw(tc, hegel.Floats[float64]().Min(0.1).Max(1)),
		probeInterval:     drawDurationMs(tc, 10, 3000),
		statsTTL:          drawDurationMs(tc, 10, 2000),
		metadataRefresh:   drawDurationMs(tc, 500, 15000),
		hooks:             hegel.Draw(tc, hegel.Booleans()),
	}
	c.requestOverhead = drawDurationMs(tc, 100, int(min(2000, c.writeTimeout.Milliseconds()/2)))
	c.requestTimeout = drawDurationMs(tc, 100, int((c.writeTimeout - c.requestOverhead).Milliseconds()))
	c.onDemandRefresh = drawDurationMs(tc, 50, int(c.metadataRefresh.Milliseconds()))
	return c
}

// RuleRestartClient replaces the client with a newly configured one and closes
// the old one while records may still be in flight.
func (mc *machine) RuleRestartClient(tc hegel.TestCase) {
	if mc.ending.Load() || !hegel.Draw(tc, hegel.WeightedBooleans(0.05)) {
		return
	}
	mc.mu.Lock()
	if time.Since(mc.lastRestart) < 10*time.Second {
		mc.mu.Unlock()
		return
	}
	mc.lastRestart = time.Now()
	mc.mu.Unlock()
	if !mc.restartMu.TryLock() {
		return
	}
	unlocked := false
	defer func() {
		if !unlocked {
			mc.restartMu.Unlock()
		}
	}()
	if mc.ending.Load() {
		return
	}

	cfg := drawConfig(tc)
	// Closing first lets rules keep producing to the closing client until the
	// swap, so records race Close.
	closeFirst := hegel.Draw(tc, hegel.Booleans())
	swapAfter := drawDurationMs(tc, 0, 200)
	gen := int(mc.gen.Add(1))
	next, err := newClientHandle(gen, cfg, mc.seeds, mc.m)
	if err != nil {
		log.Printf("client %d not created: %v", gen, err)
		if strings.Contains(err.Error(), "invalid warpstream client config") {
			assert.Unreachable("the workload draws an invalid client config", map[string]any{"err": err.Error(), "config": cfg.String()})
		} else if strings.Contains(err.Error(), "initial agent pool refresh") {
			assert.Sometimes(true, "a new client cannot reach Metadata", map[string]any{"err": err.Error()})
		} else {
			assert.Unreachable("a config that passes Validate fails NewWarpstreamClient", map[string]any{"err": err.Error(), "config": cfg.String()})
		}
		return
	}
	log.Printf("client %d: %s (close first: %t)", gen, cfg, closeFirst)
	if closeFirst {
		go mc.closeClient(mc.client())
		unlocked = true
		time.AfterFunc(swapAfter, func() {
			mc.cur.Store(next)
			mc.restartMu.Unlock()
		})
		return
	}
	old := mc.cur.Swap(next)
	go mc.closeClient(old)
}

type closeWatch struct {
	start time.Time
	bound time.Duration
}

// closeClient closes h and checks that Close resolved every record whose
// Produce call returned before Close started.
func (mc *machine) closeClient(h *clientHandle) {
	start := time.Now()
	mc.mu.Lock()
	mc.closing[h.gen] = closeWatch{start: start, bound: 2 * h.cfg.resolveBound()}
	mc.mu.Unlock()
	h.closed.Store(true)

	h.c.Close()

	mc.mu.Lock()
	delete(mc.closing, h.gen)
	mc.mu.Unlock()

	var (
		unresolved []uint64
		inFlight   int
	)
	mc.m.mu.Lock()
	for id, o := range mc.m.outstanding {
		if o.client != h {
			continue
		}
		inFlight++
		if o.kind == "produce" && !o.returnedAt.IsZero() && o.returnedAt.Before(start) && len(unresolved) < 20 {
			unresolved = append(unresolved, id)
		}
	}
	mc.m.mu.Unlock()
	assert.Always(len(unresolved) == 0, "Close resolves every record produced before it started", map[string]any{
		"client": h.gen, "unresolved": unresolved, "close_ms": time.Since(start).Milliseconds(),
	})
	if inFlight > 0 {
		assert.Sometimes(true, "the client is closed with records in flight", map[string]any{"in_flight": inFlight})
	}
	log.Printf("client %d closed in %s", h.gen, time.Since(start))
}

// waitClosing waits up to d for every client being closed to finish closing.
func (mc *machine) waitClosing(d time.Duration) {
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		mc.mu.Lock()
		n := len(mc.closing)
		mc.mu.Unlock()
		if n == 0 {
			return
		}
	}
}

// RuleEventually rarely ends the timeline with the eventually checks.
func (mc *machine) RuleEventually(tc hegel.TestCase) {
	if mc.eventuallyDisabled || !hegel.Draw(tc, hegel.WeightedBooleans(0.001)) {
		return
	}
	mc.runEventually()
}

// InvariantNothingOverdue checks no record or Close has outlived its bound.
func (mc *machine) InvariantNothingOverdue(tc hegel.TestCase) {
	mc.m.checkOverdue()
	now := time.Now()
	mc.mu.Lock()
	var late []map[string]any
	for gen, w := range mc.closing {
		if now.Sub(w.start) > w.bound {
			late = append(late, map[string]any{"client": gen, "age_ms": now.Sub(w.start).Milliseconds(), "bound_ms": w.bound.Milliseconds()})
			delete(mc.closing, gen)
		}
	}
	mc.mu.Unlock()
	for _, d := range late {
		assert.Unreachable("Close stays blocked past twice linger plus WriteTimeout", d)
	}
}

func (mc *machine) runEventually() {
	mc.eventually.Do(func() {
		mc.ending.Store(true)
		mc.restartMu.Lock()
		eventually(mc)
	})
}
