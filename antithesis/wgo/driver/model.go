package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/grafana/warpstream-go/antithesis/wgo/internal/proto"
)

const (
	// resolveSlack is added to linger + WriteTimeout to bound how long a
	// produce may stay unresolved. It covers scheduling delay, thread pauses
	// and CPU modulation, which still reach the fault-excluded driver.
	resolveSlack = 15 * time.Second

	// keepDone is how long a resolved record stays in the model, so a copy an
	// agent stores late is still attributed to it.
	keepDone = 2 * time.Minute

	// keepRejected is how long a record rejected before dispatch is remembered.
	keepRejected = 10 * time.Minute

	maxOutstanding = 4000
)

// op is one record the workload produced.
type op struct {
	spec   proto.Spec
	rec    *kgo.Record
	client *clientHandle
	kind   string
	sentAt time.Time
	bound  time.Duration
	// tooLarge is whether the record's standalone batch estimate exceeds the
	// client's BatchMaxBytes, so Produce must reject it.
	tooLarge bool
	// preCanceled is whether the record was produced with an already-canceled
	// context, so it must never be dispatched.
	preCanceled bool
	// cancelable is whether the record's context can be canceled after the
	// call, which detaches the caller without completing the produce.
	cancelable bool
	// returnedAt is when the Produce call returned; zero until then.
	returnedAt time.Time
	// copies is how many times the record appears in its ProduceSync call.
	// Each copy is encoded and sent.
	copies int

	stored     int
	storedBy   map[int32]int
	storedTS   []int64
	buffered   int
	unbuffered int
	fired      int
	overdue    bool

	doneAt time.Time
	err    error
}

type model struct {
	nextID atomic.Uint64
	active atomic.Bool

	mu          sync.Mutex
	outstanding map[uint64]*op
	done        map[uint64]*op
	rejected    map[uint64]time.Time
	lastPrune   time.Time

	acked    atomic.Int64
	failed   atomic.Int64
	rejects  atomic.Int64
	storedN  atomic.Int64
	dupes    atomic.Int64
	lateFail atomic.Int64
}

func newModel() *model {
	m := &model{
		outstanding: map[uint64]*op{},
		done:        map[uint64]*op{},
		rejected:    map[uint64]time.Time{},
	}
	m.nextID.Store(1)
	return m
}

func (m *model) full() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.outstanding) >= maxOutstanding
}

// register records an op as sent, before the client sees it.
func (m *model) register(o *op) {
	m.mu.Lock()
	m.outstanding[o.spec.ID] = o
	m.mu.Unlock()
}

func (m *model) markReturned(o *op) {
	m.mu.Lock()
	o.returnedAt = time.Now()
	m.mu.Unlock()
}

func (m *model) lookup(id uint64) *op {
	m.mu.Lock()
	defer m.mu.Unlock()
	if o := m.outstanding[id]; o != nil {
		return o
	}
	return m.done[id]
}

// store records copies an agent stored before acknowledging them, checking
// each against its own metadata.
func (m *model) store(agent int32, recs []proto.StoredRecord) {
	for _, r := range recs {
		v, problems, ok := proto.Verify(r)
		produced := ok && v.ID > 0 && v.ID < m.nextID.Load()
		assert.Always(ok && produced && len(problems) == 0, "agents only store records the workload produced, unchanged", map[string]any{
			"agent": agent, "topic": r.Topic, "partition": r.Partition, "id": v.ID,
			"problems": problems, "produced": produced, "timestamp_ms": r.TimestampMs,
			"key_len": len(r.Key), "value_len": len(r.Value), "headers": len(r.Headers),
		})
		if !ok {
			continue
		}
		m.storedN.Add(1)
		m.mu.Lock()
		if at, rej := m.rejected[v.ID]; rej {
			assert.Unreachable("a record rejected before dispatch is never stored", map[string]any{
				"agent": agent, "id": v.ID, "topic": r.Topic, "partition": r.Partition, "rejected_at": at.String(),
			})
		}
		o := m.outstanding[v.ID]
		if o == nil {
			o = m.done[v.ID]
		}
		if o != nil {
			o.stored++
			if o.storedBy == nil {
				o.storedBy = map[int32]int{}
			}
			o.storedBy[agent]++
			maxAgents, copies := o.client.cfg.maxHedgeAgents, max(1, o.copies)
			assert.Always(o.stored <= copies*maxAgents && o.storedBy[agent] <= copies, "a record is sent to at most MaxHedgeAgents agents, each once", map[string]any{
				"id": v.ID, "agent": agent, "stored": o.stored, "stored_by": o.storedBy, "max_hedge_agents": maxAgents, "kind": o.kind, "copies": copies,
			})
			if len(o.storedTS) < 8 {
				o.storedTS = append(o.storedTS, r.TimestampMs)
			}
			if o.stored == 2 {
				m.dupes.Add(1)
				assert.Sometimes(true, "a record is stored more than once", map[string]any{"id": v.ID, "agent": agent})
			}
			if !o.doneAt.IsZero() && o.err != nil {
				m.lateFail.Add(1)
				assert.Sometimes(true, "a record whose produce failed is stored anyway", map[string]any{"id": v.ID, "agent": agent})
			}
		}
		m.mu.Unlock()
	}
}

func (m *model) hookBuffered(id uint64) {
	m.mu.Lock()
	if o := m.outstanding[id]; o != nil {
		o.buffered++
	}
	m.mu.Unlock()
}

func (m *model) hookUnbuffered(id uint64) {
	m.mu.Lock()
	o := m.outstanding[id]
	if o == nil {
		o = m.done[id]
	}
	var after bool
	if o != nil {
		o.unbuffered++
		after = !o.doneAt.IsZero()
	}
	m.mu.Unlock()
	assert.Always(!after, "the unbuffered hook fires before the record's outcome is reported", map[string]any{"id": id})
}

func isSizeRejection(err error) bool {
	return errors.Is(err, kerr.MessageTooLarge)
}

func isNoAgentRejection(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no agent assigned")
}

func isClosedRejection(err error) bool {
	return err != nil && strings.Contains(err.Error(), "record buffer is closed")
}

// complete checks and records the outcome a promise or ProduceSync result
// reported for o.
func (m *model) complete(o *op, rec *kgo.Record, err error) {
	now := time.Now()
	m.mu.Lock()
	o.fired++
	fired := o.fired
	if fired == 1 {
		o.doneAt = now
		o.err = err
		delete(m.outstanding, o.spec.ID)
		m.done[o.spec.ID] = o
	}
	stored := o.stored
	storedTS := append([]int64(nil), o.storedTS...)
	buffered, unbuffered := o.buffered, o.unbuffered
	m.mu.Unlock()

	details := map[string]any{
		"id": o.spec.ID, "client": o.client.gen, "kind": o.kind, "topic": o.spec.Topic, "partition": o.spec.Partition,
		"fired": fired, "stored": stored, "elapsed_ms": now.Sub(o.sentAt).Milliseconds(),
		"too_large": o.tooLarge, "pre_canceled": o.preCanceled, "err": errString(err),
	}
	assert.Always(fired == 1, "a produce outcome is reported exactly once", details)
	if fired != 1 {
		return
	}
	assert.Always(rec == o.rec, "an outcome reports the record it was given", details)
	if o.client.cfg.hooks {
		assert.Always(buffered >= 1 && unbuffered == 1, "the produce hooks fire once each per record", map[string]any{
			"id": o.spec.ID, "buffered": buffered, "unbuffered": unbuffered, "kind": o.kind,
		})
	}

	defer m.reuse(o, err)

	if err == nil {
		m.acked.Add(1)
		assert.Sometimes(true, "a produce is acknowledged", nil)
		assert.Always(stored > 0, "an acknowledged record was stored by an agent", details)
		assert.Always(!o.tooLarge, "a record over BatchMaxBytes is never acknowledged", details)
		assert.Always(!o.preCanceled, "a record produced with a canceled context is never acknowledged", details)
		ts := rec.Timestamp.UnixMilli()
		sameTS := true
		for _, s := range storedTS {
			if s != ts {
				sameTS = false
			}
		}
		details["record_ts"] = ts
		details["stored_ts"] = storedTS
		assert.Always(sameTS, "an acknowledged record is stored with the timestamp it reports", details)
		if o.spec.Topic == proto.GrowTopic && o.spec.Partition >= proto.GrowInitialPartitions {
			assert.Sometimes(true, "a record to a partition added after startup is acknowledged", details)
		}
		return
	}

	m.failed.Add(1)
	sizeRejected := isSizeRejection(err)
	if o.tooLarge {
		assert.Always(sizeRejected, "a record over BatchMaxBytes is rejected as too large", details)
	} else {
		assert.Always(!sizeRejected, "a record within BatchMaxBytes is not rejected as too large", details)
	}
	preDispatch := sizeRejected || isNoAgentRejection(err) || isClosedRejection(err) || (o.preCanceled && errors.Is(err, context.Canceled))
	if (sizeRejected || isNoAgentRejection(err)) && o.spec.TimestampMs == 0 {
		assert.Always(rec.Timestamp.IsZero(), "a record rejected before routing keeps its unset timestamp", details)
	}
	switch {
	case isClosedRejection(err):
		assert.Sometimes(true, "a record is rejected because the client closed", details)
	case sizeRejected:
		assert.Sometimes(true, "a record is rejected as too large", nil)
	case isNoAgentRejection(err):
		assert.Sometimes(true, "a record is rejected because no agent is assigned", details)
	case errors.Is(err, context.Canceled) && !o.preCanceled:
		assert.Sometimes(true, "a produce is detached by its context", details)
	case errors.Is(err, kgo.ErrRecordTimeout):
		assert.Sometimes(true, "a produce fails after exhausting its retries", details)
	default:
		assert.Sometimes(true, "a produce fails with another error", details)
	}
	if preDispatch {
		m.rejects.Add(1)
		assert.Always(stored == 0, "a record rejected before dispatch is never stored", details)
		m.mu.Lock()
		m.rejected[o.spec.ID] = now
		m.mu.Unlock()
	}
}

// reuse overwrites a completed record in place, as a caller that pools records
// may. The client must have captured everything it sends by completion, so a
// copy stored afterwards that carries these bytes fails its checksum. An
// outcome caused by a context cancel is not a completion.
func (m *model) reuse(o *op, err error) {
	if o.cancelable && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return
	}
	r := o.rec
	for i := range r.Key {
		r.Key[i] ^= 0xa5
	}
	for i := range r.Value {
		r.Value[i] ^= 0xa5
	}
	for _, h := range r.Headers {
		for i := range h.Value {
			h.Value[i] ^= 0xa5
		}
	}
	r.Topic = "reused"
	r.Partition = -7
	r.Timestamp = time.UnixMilli(7)
}

// checkOverdue asserts no record has stayed unresolved past its bound. Each
// overdue record is reported once.
func (m *model) checkOverdue() {
	now := time.Now()
	var late []map[string]any
	m.mu.Lock()
	for _, o := range m.outstanding {
		if o.overdue || now.Sub(o.sentAt) <= o.bound {
			continue
		}
		o.overdue = true
		late = append(late, map[string]any{
			"id": o.spec.ID, "client": o.client.gen, "kind": o.kind, "topic": o.spec.Topic,
			"partition": o.spec.Partition, "age_ms": now.Sub(o.sentAt).Milliseconds(),
			"bound_ms": o.bound.Milliseconds(), "stored": o.stored, "client_closed": o.client.closed.Load(),
		})
	}
	if now.Sub(m.lastPrune) > 10*time.Second {
		m.lastPrune = now
		for id, o := range m.done {
			if now.Sub(o.doneAt) > keepDone {
				delete(m.done, id)
			}
		}
		for id, at := range m.rejected {
			if now.Sub(at) > keepRejected {
				delete(m.rejected, id)
			}
		}
	}
	m.mu.Unlock()
	for _, d := range late {
		assert.Unreachable("a produce stays unresolved past linger plus WriteTimeout", d)
	}
}

// outstandingSummary lists up to n unresolved records with their ages.
func (m *model) outstandingSummary(n int) (int, []map[string]any) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []map[string]any
	for _, o := range m.outstanding {
		if len(out) >= n {
			break
		}
		out = append(out, map[string]any{
			"id": o.spec.ID, "client": o.client.gen, "kind": o.kind, "age_ms": now.Sub(o.sentAt).Milliseconds(),
			"topic": o.spec.Topic, "partition": o.spec.Partition, "stored": o.stored,
		})
	}
	return len(m.outstanding), out
}

func (m *model) stats() string {
	n, _ := m.outstandingSummary(0)
	return fmt.Sprintf("outstanding=%d acked=%d failed=%d rejected=%d stored=%d duplicates=%d failed_but_stored=%d",
		n, m.acked.Load(), m.failed.Load(), m.rejects.Load(), m.storedN.Load(), m.dupes.Load(), m.lateFail.Load())
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
