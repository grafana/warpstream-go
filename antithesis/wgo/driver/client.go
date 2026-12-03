package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/grafana/warpstream-go/antithesis/wgo/internal/proto"
	"github.com/grafana/warpstream-go/pkg/wgo"
)

// clientConfig is the part of a wgo client's configuration the workload draws.
type clientConfig struct {
	linger            time.Duration
	batchMaxBytes     int32
	writeTimeout      time.Duration
	requestTimeout    time.Duration
	requestOverhead   time.Duration
	dialTimeout       time.Duration
	minHedgeDelay     time.Duration
	maxHedgeAgents    int
	slowMultiplier    float64
	maxSlowFraction   float64
	faultyThreshold   float64
	maxFaultyFraction float64
	probeInterval     time.Duration
	statsTTL          time.Duration
	metadataRefresh   time.Duration
	onDemandRefresh   time.Duration
	hooks             bool
}

// setupConfig is the first client's configuration, used before any draw.
func setupConfig() clientConfig {
	return clientConfig{
		linger:            20 * time.Millisecond,
		batchMaxBytes:     64 * 1024,
		writeTimeout:      4 * time.Second,
		requestTimeout:    2 * time.Second,
		requestOverhead:   time.Second,
		dialTimeout:       500 * time.Millisecond,
		minHedgeDelay:     200 * time.Millisecond,
		maxHedgeAgents:    3,
		slowMultiplier:    2,
		maxSlowFraction:   0.5,
		faultyThreshold:   0.2,
		maxFaultyFraction: 0.5,
		probeInterval:     500 * time.Millisecond,
		statsTTL:          500 * time.Millisecond,
		metadataRefresh:   5 * time.Second,
		onDemandRefresh:   500 * time.Millisecond,
		hooks:             true,
	}
}

func (c clientConfig) resolveBound() time.Duration {
	return c.linger + c.writeTimeout + resolveSlack
}

func (c clientConfig) String() string {
	return fmt.Sprintf("linger=%s batchMaxBytes=%d writeTimeout=%s requestTimeout=%s+%s minHedgeDelay=%s maxHedgeAgents=%d faulty=%.2f/%.2f slow=%.1f/%.2f probe=%s refresh=%s/%s hooks=%t",
		c.linger, c.batchMaxBytes, c.writeTimeout, c.requestTimeout, c.requestOverhead, c.minHedgeDelay, c.maxHedgeAgents,
		c.faultyThreshold, c.maxFaultyFraction, c.slowMultiplier, c.maxSlowFraction, c.probeInterval, c.metadataRefresh, c.onDemandRefresh, c.hooks)
}

// clientHandle is one generation of the wgo client under test.
type clientHandle struct {
	gen    int
	cfg    clientConfig
	c      *wgo.WarpstreamClient
	reg    *prometheus.Registry
	closed atomic.Bool
}

// metrics returns the client's warpstream_ metrics whose names contain one of
// substrs, keyed by name and labels.
func (h *clientHandle) metrics(substrs ...string) map[string]float64 {
	out := map[string]float64{}
	families, err := h.reg.Gather()
	if err != nil {
		return out
	}
	for _, f := range families {
		match := false
		for _, s := range substrs {
			match = match || strings.Contains(f.GetName(), s)
		}
		if !match {
			continue
		}
		for _, m := range f.GetMetric() {
			key := f.GetName()
			for _, l := range m.GetLabel() {
				key += "," + l.GetName() + "=" + l.GetValue()
			}
			var v float64
			switch {
			case m.GetCounter() != nil:
				v = m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				v = m.GetGauge().GetValue()
			default:
				continue
			}
			if v != 0 {
				out[key] = v
			}
		}
	}
	return out
}

// quietLogger drops franz-go's per-connection warnings, which repeat for every
// dial while an agent is down and would swamp the run's log budget.
type quietLogger struct{ kgo.Logger }

func (l quietLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	if strings.HasPrefix(msg, "unable to open connection to broker") || strings.HasPrefix(msg, "read from broker errored") {
		return
	}
	l.Logger.Log(level, msg, keyvals...)
}

// recordHook injects a header when a record is buffered, as a tracing hook
// injects its trace context, and counts both produce-record hooks.
type recordHook struct{ m *model }

func (h recordHook) OnProduceRecordBuffered(r *kgo.Record) {
	id, ok := recordID(r)
	if !ok {
		return
	}
	r.Headers = append(r.Headers, kgo.RecordHeader{Key: proto.HookHeader, Value: []byte(strconv.FormatUint(id, 10))})
	h.m.hookBuffered(id)
}

func (h recordHook) OnProduceRecordUnbuffered(r *kgo.Record, _ error) {
	if id, ok := recordID(r); ok {
		h.m.hookUnbuffered(id)
	}
}

func recordID(r *kgo.Record) (uint64, bool) {
	for _, h := range r.Headers {
		if h.Key != proto.MetaHeader {
			continue
		}
		for i, b := range h.Value {
			if b == '|' {
				id, err := strconv.ParseUint(string(h.Value[:i]), 10, 64)
				return id, err == nil
			}
		}
	}
	return 0, false
}

func newClientHandle(gen int, cfg clientConfig, seeds []string, m *model) (*clientHandle, error) {
	opts := []wgo.Opt{
		wgo.WithAddress(seeds...),
		wgo.WithTopic(proto.MainTopic),
		wgo.WithClientID("wgo-antithesis-" + strconv.Itoa(gen)),
		wgo.WithDialTimeout(cfg.dialTimeout),
		wgo.WithWriteTimeout(cfg.writeTimeout),
		wgo.WithLinger(cfg.linger),
		wgo.WithBatchMaxBytes(cfg.batchMaxBytes),
		wgo.WithProduceRequestTimeout(cfg.requestTimeout),
		wgo.WithProduceRequestTimeoutOverhead(cfg.requestOverhead),
		wgo.WithHealthCheckSlowMultiplier(cfg.slowMultiplier),
		wgo.WithHealthCheckMaxSlowFraction(cfg.maxSlowFraction),
		wgo.WithHealthCheckFaultyThreshold(cfg.faultyThreshold),
		wgo.WithHealthCheckMaxFaultyFraction(cfg.maxFaultyFraction),
		wgo.WithHedgerMinHedgeDelay(cfg.minHedgeDelay),
		wgo.WithHedgerMaxHedgeAgents(cfg.maxHedgeAgents),
		wgo.WithDemoterProbeInterval(cfg.probeInterval),
		wgo.WithClusterStatsTTL(cfg.statsTTL),
		wgo.WithMetadataRefreshInterval(cfg.metadataRefresh),
		wgo.WithOnDemandMetadataRefreshInterval(cfg.onDemandRefresh),
	}
	if cfg.hooks {
		opts = append(opts, wgo.WithHooks(recordHook{m: m}))
	}
	logger := quietLogger{kgo.BasicLogger(os.Stdout, kgo.LogLevelWarn, func() string {
		return time.Now().UTC().Format("15:04:05.000000") + " client" + strconv.Itoa(gen) + " "
	})}
	reg := prometheus.NewRegistry()
	c, err := wgo.NewWarpstreamClient(logger, reg, opts...)
	if err != nil {
		return nil, err
	}
	return &clientHandle{gen: gen, cfg: cfg, c: c, reg: reg}, nil
}

// Copies of the client's admission estimate: a record whose standalone
// uncompressed batch exceeds BatchMaxBytes is rejected.
const recordBatchHeaderBytes = 4 + 8 + 4 + 49

func recordEstimateBytes(r *kgo.Record) int64 {
	lengthField := int64(1) +
		int64(kbin.VarlongLen(0)) +
		int64(kbin.VarintLen(0)) +
		int64(kbin.VarintLen(int32(len(r.Key)))) + int64(len(r.Key)) +
		int64(kbin.VarintLen(int32(len(r.Value)))) + int64(len(r.Value)) +
		int64(kbin.VarintLen(int32(len(r.Headers))))
	for _, h := range r.Headers {
		lengthField += int64(kbin.VarintLen(int32(len(h.Key)))) + int64(len(h.Key)) +
			int64(kbin.VarintLen(int32(len(h.Value)))) + int64(len(h.Value))
	}
	return int64(kbin.VarintLen(int32(lengthField))) + lengthField
}

func standaloneEstimate(r *kgo.Record) int64 {
	return recordBatchHeaderBytes + recordEstimateBytes(r)
}
