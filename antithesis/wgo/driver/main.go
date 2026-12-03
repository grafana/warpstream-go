// Command driver is the Antithesis workload for the wgo client. It runs the
// real client in-process against fake WarpStream agents, produces records
// that describe themselves, serves the store the agents persist records to,
// and checks what the client reports against what the agents stored.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/antithesishq/antithesis-sdk-go/lifecycle"
	"github.com/antithesishq/antithesis-sdk-go/random"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"hegel.dev/go/hegel"

	"github.com/grafana/warpstream-go/antithesis/wgo/internal/proto"
)

func main() {
	log.SetFlags(log.Lmicroseconds | log.LUTC)
	log.SetOutput(os.Stdout)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sig
		log.Printf("driver shutting down")
		os.Exit(0)
	}()

	hosts := strings.Split(envOr("AGENTS", "agent1,agent2,agent3,agent4"), ",")
	var (
		agents []int32
		seeds  []string
	)
	for i, h := range hosts {
		agents = append(agents, proto.AgentNodeID(i))
		seeds = append(seeds, h+":9092")
	}

	if dir := os.Getenv("GOCOVERDIR"); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	if dir := os.Getenv("GOCOVERDIR"); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	m := newModel()
	ctl := newController(envOr("CONTROL_PATH", "/control/control.json"), agents)
	if err := ctl.init(); err != nil {
		log.Fatalf("write control: %v", err)
	}
	go serveStore(m)

	waitForAgents(seeds)

	mc := &machine{m: m, ctl: ctl, seeds: seeds, closing: map[int]closeWatch{}}
	mc.eventuallyDisabled = os.Getenv("DRIVER_EVENTUALLY_DISABLED") != ""
	mc.gen.Store(1)
	var h *clientHandle
	for {
		var err error
		h, err = newClientHandle(1, setupConfig(), seeds, m)
		if err == nil {
			break
		}
		log.Printf("waiting for the first client: %v", err)
		time.Sleep(time.Second)
	}
	mc.cur.Store(h)
	log.Printf("client 1: %s", h.cfg)
	waitForProduce(mc)

	lifecycle.SetupComplete(map[string]any{"agents": len(agents)})
	log.Printf("setup complete; waiting for /workload-active")
	for {
		if _, err := os.Stat("/workload-active"); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	assert.Reachable("the workload starts", nil)
	m.active.Store(true)
	log.Printf("workload active")
	go func() {
		for range time.Tick(30 * time.Second) {
			log.Printf("stats: %s", m.stats())
		}
	}()

	if s := os.Getenv("DRIVER_EVENTUALLY_AFTER"); s != "" {
		secs, err := strconv.Atoi(s)
		if err != nil {
			log.Fatalf("DRIVER_EVENTUALLY_AFTER: %v", err)
		}
		time.AfterFunc(time.Duration(secs)*time.Second, mc.runEventually)
	}

	hegel.Workload(func(tc hegel.TestCase) {
		hegel.RunStateful(tc, mc,
			hegel.WithConcurrency(),
			hegel.WithStatefulStepCount(math.MaxInt),
			hegel.WithAlwaysCheckInvariants("InvariantNothingOverdue"),
		)
	},
		hegel.WithPhases(hegel.PhaseGenerate),
		hegel.WithBackend(hegel.BackendURandom),
		hegel.WithDatabase(""),
		hegel.SuppressHealthCheck(hegel.AllHealthChecks()...),
	)
}

// clientGoroutines counts goroutines running wgo or franz-go client code, with
// the first few stacks.
func clientGoroutines() (int, []string) {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	var (
		count  int
		stacks []string
	)
	for _, g := range strings.Split(string(buf), "\n\n") {
		if !strings.Contains(g, "warpstream-go/pkg/wgo.") && !strings.Contains(g, "franz-go/pkg/kgo.") {
			continue
		}
		count++
		if len(stacks) < 5 {
			stacks = append(stacks, g[:min(len(g), 1500)])
		}
	}
	return count, stacks
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func itoa(n int32) string { return strconv.Itoa(int(n)) }

func serveStore(m *model) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /store", func(w http.ResponseWriter, r *http.Request) {
		var req proto.StoreRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.store(req.Agent, req.Records)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, m.stats())
	})
	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

// agentAnswers reports whether the agent at addr answers a Metadata request.
func agentAnswers(addr string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.DialTimeout(time.Second), kgo.RequestRetries(0))
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = cl.Request(ctx, kmsg.NewPtrMetadataRequest())
	return err
}

func waitForAgents(seeds []string) {
	last := map[string]string{}
	for {
		ready := 0
		for _, s := range seeds {
			err := agentAnswers(s)
			msg := "ok"
			if err != nil {
				msg = err.Error()
			} else {
				ready++
			}
			if last[s] != msg {
				log.Printf("agent %s: %s", s, msg)
				last[s] = msg
			}
		}
		if ready == len(seeds) {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// waitForProduce produces one record to every partition until all are
// acknowledged, so setup completes only once the system serves produces.
func waitForProduce(mc *machine) {
	for attempt := 1; ; attempt++ {
		ok, errs := produceEveryPartition(mc, mc.client(), 10*time.Second)
		if ok {
			return
		}
		log.Printf("setup produce errors: %v", errs)
		log.Printf("setup produce attempt %d not fully acknowledged", attempt)
		time.Sleep(time.Second)
	}
}

// produceEveryPartition produces one fixed record to every partition the
// agents serve, and reports whether all were acknowledged, with the distinct
// errors of those that weren't.
func produceEveryPartition(mc *machine, h *clientHandle, timeout time.Duration) (bool, []string) {
	var (
		ops     []*op
		records []*kgo.Record
	)
	for _, t := range []struct {
		topic string
		n     int32
	}{{proto.MainTopic, proto.MainPartitions}, {proto.GrowTopic, mc.ctl.grown()}} {
		for p := int32(0); p < t.n; p++ {
			id := mc.m.nextID.Add(1) - 1
			spec := proto.Spec{ID: id, Topic: t.topic, Partition: p, Value: []byte("probe"), Hooked: h.cfg.hooks}
			rec := &kgo.Record{Topic: t.topic, Partition: p, Value: spec.Value,
				Headers: []kgo.RecordHeader{{Key: proto.MetaHeader, Value: []byte(spec.Meta())}}}
			o := &op{spec: spec, rec: rec, client: h, kind: "probe", sentAt: time.Now(), bound: h.cfg.resolveBound()}
			mc.m.register(o)
			ops = append(ops, o)
			records = append(records, rec)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	results := h.c.ProduceSync(ctx, records)
	ok := true
	var errs []string
	for i, res := range results {
		mc.m.complete(ops[i], res.Record, res.Err)
		if res.Err != nil {
			ok = false
			msg := fmt.Sprintf("%s/%d: %v", ops[i].spec.Topic, ops[i].spec.Partition, res.Err)
			if len(errs) < 8 {
				errs = append(errs, msg)
			}
		}
	}
	return ok, errs
}

// eventually stops faults, heals the agents, and checks the client recovers:
// every record resolves, every partition accepts produces again, and Close
// returns. Then it ends the timeline.
func eventually(mc *machine) {
	log.Printf("eventually: stopping faults")
	if cmd := os.Getenv("ANTITHESIS_STOP_FAULTS"); cmd != "" {
		if out, err := exec.Command(cmd, "3600").CombinedOutput(); err != nil {
			log.Printf("eventually: %s: %v: %s", cmd, err, out)
		}
	}
	mc.ctl.heal()

	deadline := time.Now().Add(3 * time.Minute)
	recovered := false
	for time.Now().Before(deadline) {
		ready := 0
		for _, s := range mc.seeds {
			if agentAnswers(s) == nil {
				ready++
			}
		}
		if ready == len(mc.seeds) {
			recovered = true
			break
		}
		time.Sleep(time.Second)
	}
	log.Printf("eventually: assertions start")
	assert.Always(recovered, "agents serve again once faults stop", nil)
	if !recovered {
		log.Printf("eventually: ending the timeline")
		os.Exit(0)
	}

	h := mc.client()
	wait := time.Now().Add(h.cfg.resolveBound() + 30*time.Second)
	for time.Now().Before(wait) {
		if n, _ := mc.m.outstandingSummary(0); n == 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	n, sample := mc.m.outstandingSummary(10)
	assert.Always(n == 0, "every produce resolves once faults stop", map[string]any{"outstanding": n, "sample": sample})

	var (
		served bool
		errs   []string
	)
	for attempt := 0; attempt < 12 && !served; attempt++ {
		served, errs = produceEveryPartition(mc, h, h.cfg.resolveBound())
		if !served {
			time.Sleep(5 * time.Second)
		}
	}
	assert.Always(served, "every partition accepts produces once faults stop", map[string]any{"client": h.gen, "config": h.cfg.String(), "errors": errs})

	// Agents demoted during the faults stay demoted until their errors age out
	// of the stats window. Producing keeps probes going so they can recover.
	// The demoted-agents gauge reads 0 while demotion is suppressed, so a clean
	// state also needs no suppression.
	demotion := func() (demoted, suppressed float64) {
		for k, v := range h.metrics("demoter_demoted_agents", "demoter_demotion_suppressed") {
			if strings.HasPrefix(k, "warpstream_demoter_demotion_suppressed") {
				suppressed += v
			} else {
				demoted += v
			}
		}
		return demoted, suppressed
	}
	// Errors from the faults count until they age out of the 60s stats window,
	// so keep traffic flowing for a window and a bucket before judging.
	restoreStart := time.Now()
	demoted, suppressed := demotion()
	for served && (time.Since(restoreStart) < 70*time.Second || demoted+suppressed > 0) && time.Since(restoreStart) < 150*time.Second {
		time.Sleep(2 * time.Second)
		_, _ = produceEveryPartition(mc, h, h.cfg.resolveBound())
		demoted, suppressed = demotion()
	}
	if served {
		assert.Always(demoted+suppressed == 0, "demoted agents are restored once faults stop", map[string]any{
			"demoted": demoted, "suppressed": suppressed, "client": h.gen, "config": h.cfg.String(), "metrics": h.metrics("demoter"),
		})
	}

	// With no agent demoted, one agent failing every request must not fail a
	// produce: the cascade after a primary failure always tries another agent.
	if served && demoted+suppressed == 0 && h.cfg.maxHedgeAgents >= 2 {
		bad := mc.ctl.agents[random.GetRandom()%uint64(len(mc.ctl.agents))]
		b := proto.Behaviour{Name: "broken"}
		switch random.GetRandom() % 3 {
		case 0:
			b.ErrorPct, b.ErrorCodes = 100, retriableCodes
		case 1:
			b.OmitPct = 100
		default:
			b.ClosePct = 100
		}
		b.StoreOnError = random.GetRandom()%2 == 0
		before := h.metrics("demoter", "failed_total", "hedge_candidates")
		mc.ctl.force(bad, b)
		ok, errs := produceEveryPartition(mc, h, h.cfg.resolveBound())
		details := map[string]any{
			"agent": bad, "behaviour": b, "client": h.gen, "config": h.cfg.String(), "errors": errs,
			"metrics_before": before, "metrics_after": h.metrics("demoter", "failed_total", "hedge_candidates"),
		}
		if !ok {
			log.Printf("eventually: with agent %d %s: %v", bad, b.Name, details)
		}
		assert.Always(ok, "with one agent broken, every partition still accepts produces", details)
		mc.ctl.force(bad, proto.Healthy())
	}

	// A stalled agent must not fail a produce either: the hedge timer fires a
	// fallback at about MinHedgeDelay, well inside WriteTimeout. A SlowMultiplier
	// near 1 counts any agent above the mean latency as slow, which trips the
	// slow-fraction guard in a healthy cluster (FINDINGS.md), so it's left out.
	if served && demoted+suppressed == 0 && h.cfg.maxHedgeAgents >= 2 && h.cfg.minHedgeDelay+time.Second < h.cfg.writeTimeout && h.cfg.slowMultiplier >= 1.5 {
		slow := mc.ctl.agents[random.GetRandom()%uint64(len(mc.ctl.agents))]
		stall := int(3 * h.cfg.writeTimeout.Milliseconds())
		mc.ctl.force(slow, proto.Behaviour{Name: "stalled", LatencyMinMs: stall, LatencyMaxMs: stall})
		before := h.metrics("hedge", "failed_total")
		ok, errs := produceEveryPartition(mc, h, h.cfg.resolveBound())
		details := map[string]any{
			"agent": slow, "client": h.gen, "config": h.cfg.String(), "errors": errs,
			"metrics_before": before, "metrics_after": h.metrics("hedge", "failed_total"),
		}
		if !ok {
			log.Printf("eventually: with agent %d stalled: %v", slow, details)
		}
		assert.Always(ok, "with one agent stalled, every partition still accepts produces through a hedge", details)
		mc.ctl.force(slow, proto.Healthy())
	}

	closed := make(chan struct{})
	go func() {
		h.c.Close()
		close(closed)
	}()
	select {
	case <-closed:
		assert.Always(true, "the client closes once faults stop", nil)
		records, bytes := h.c.BufferedProduceRecords(), h.c.BufferedProduceBytes()
		assert.Always(records == 0 && bytes == 0, "buffered record and byte counts return to zero once the client closes", map[string]any{
			"records": records, "bytes": bytes, "client": h.gen,
		})
		mc.waitClosing(h.cfg.resolveBound())
		leaked, stacks := clientGoroutines()
		for deadline := time.Now().Add(h.cfg.resolveBound()); leaked > 0 && time.Now().Before(deadline); {
			time.Sleep(500 * time.Millisecond)
			leaked, stacks = clientGoroutines()
		}
		assert.Always(leaked == 0, "no client goroutine outlives Close", map[string]any{"goroutines": leaked, "stacks": stacks})
	case <-time.After(h.cfg.resolveBound()):
		assert.Always(false, "the client closes once faults stop", map[string]any{"client": h.gen})
	}
	log.Printf("eventually: ending the timeline")
	os.Exit(0)
}
