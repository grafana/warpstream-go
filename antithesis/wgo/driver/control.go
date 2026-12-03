package main

import (
	"log"
	"slices"
	"sync"

	"github.com/twmb/franz-go/pkg/kerr"
	"hegel.dev/go/hegel"

	"github.com/grafana/warpstream-go/antithesis/wgo/internal/proto"
)

// controller owns the control file the agents read on every request.
type controller struct {
	path   string
	agents []int32

	mu     sync.Mutex
	c      proto.Control
	frozen bool
}

func newController(path string, agents []int32) *controller {
	return &controller{path: path, agents: agents, c: proto.DefaultControl(agents)}
}

func (ct *controller) write() {
	ct.c.Seq++
	if err := proto.WriteControl(ct.path, ct.c); err != nil {
		log.Printf("write control: %v", err)
	}
}

func (ct *controller) init() error {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	ct.c.Seq++
	return proto.WriteControl(ct.path, ct.c)
}

// update applies fn and writes the result, unless an eventually froze the
// control state.
func (ct *controller) update(fn func(c *proto.Control) string) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	if ct.frozen {
		return
	}
	if what := fn(&ct.c); what != "" {
		ct.write()
		log.Printf("control seq %d: %s", ct.c.Seq, what)
	}
}

// heal restores every agent's behaviour and Metadata, keeping grown
// partitions, and freezes the control state.
func (ct *controller) heal() {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	ct.frozen = true
	grown, seq := ct.grownLocked(), ct.c.Seq
	ct.c = proto.DefaultControl(ct.agents)
	ct.c.Seq = seq
	for i := range ct.c.Topics {
		if ct.c.Topics[i].Name == proto.GrowTopic {
			ct.c.Topics[i].Partitions = grown
		}
	}
	ct.write()
	log.Printf("control seq %d: healed and frozen", ct.c.Seq)
}

// force sets one agent's behaviour even while the control state is frozen.
func (ct *controller) force(agent int32, b proto.Behaviour) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	agents := make(map[int32]proto.Behaviour, len(ct.c.Agents))
	for k, v := range ct.c.Agents {
		agents[k] = v
	}
	agents[agent] = b
	ct.c.Agents = agents
	ct.write()
	log.Printf("control seq %d: agent %d is %s (forced)", ct.c.Seq, agent, b.Name)
}

func (ct *controller) grownLocked() int32 {
	t, _ := ct.c.Topic(proto.GrowTopic)
	return t.Partitions
}

func (ct *controller) grown() int32 {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	return ct.grownLocked()
}

var (
	retriableCodes    = []int16{kerr.NotLeaderForPartition.Code, kerr.RequestTimedOut.Code, kerr.NotEnoughReplicas.Code, kerr.KafkaStorageError.Code, kerr.LeaderNotAvailable.Code, kerr.UnknownTopicOrPartition.Code}
	nonRetriableCodes = []int16{kerr.InvalidRecord.Code, kerr.TopicAuthorizationFailed.Code, kerr.PolicyViolation.Code, kerr.UnknownServerError.Code}
)

// drawBehaviour draws how one agent should misbehave.
func drawBehaviour(tc hegel.TestCase) proto.Behaviour {
	b := proto.Healthy()
	switch hegel.Draw(tc, hegel.Integers(0, 10)) {
	case 0, 1:
	case 10:
		b.Name = "throttling"
		b.ThrottleMaxMs = hegel.Draw(tc, hegel.Integers(100, 10000))
	case 2:
		b.Name = "slow"
		b.LatencyMinMs = hegel.Draw(tc, hegel.Integers(100, 800))
		b.LatencyMaxMs = b.LatencyMinMs + hegel.Draw(tc, hegel.Integers(0, 1500))
	case 3:
		b.Name = "stalled"
		b.LatencyMinMs = hegel.Draw(tc, hegel.Integers(2000, 6000))
		b.LatencyMaxMs = b.LatencyMinMs + hegel.Draw(tc, hegel.Integers(0, 8000))
	case 4:
		b.Name = "flaky"
		b.ErrorPct = hegel.Draw(tc, hegel.Integers(10, 70))
		b.ErrorCodes = retriableCodes
	case 5:
		b.Name = "failing"
		b.ErrorPct = 100
		b.ErrorCodes = retriableCodes
	case 6:
		b.Name = "rejecting"
		b.ErrorPct = hegel.Draw(tc, hegel.Integers(5, 40))
		b.ErrorCodes = nonRetriableCodes
	case 7:
		b.Name = "omitting"
		b.OmitPct = hegel.Draw(tc, hegel.Integers(10, 100))
	case 8:
		b.Name = "dropping"
		b.ClosePct = hegel.Draw(tc, hegel.Integers(10, 60))
	default:
		b.Name = "mixed"
		b.LatencyMinMs = hegel.Draw(tc, hegel.Integers(0, 500))
		b.LatencyMaxMs = b.LatencyMinMs + hegel.Draw(tc, hegel.Integers(0, 3000))
		b.ErrorPct = hegel.Draw(tc, hegel.Integers(0, 50))
		b.ErrorCodes = append(append([]int16(nil), retriableCodes...), nonRetriableCodes[:1]...)
		b.OmitPct = hegel.Draw(tc, hegel.Integers(0, 20))
		b.ClosePct = hegel.Draw(tc, hegel.Integers(0, 20))
	}
	if b.ErrorPct > 0 || b.OmitPct > 0 || b.ClosePct > 0 {
		b.StoreOnError = hegel.Draw(tc, hegel.Booleans())
	}
	return b
}

// changeMetadata draws one change to what Metadata reports.
func (ct *controller) changeMetadata(tc hegel.TestCase) {
	kind := hegel.Draw(tc, hegel.Integers(0, 11))
	pickTP := func() proto.TP {
		if hegel.Draw(tc, hegel.Booleans()) {
			return proto.TP{Topic: proto.MainTopic, Partition: hegel.Draw(tc, hegel.Integers(int32(0), proto.MainPartitions-1))}
		}
		return proto.TP{Topic: proto.GrowTopic, Partition: hegel.Draw(tc, hegel.Integers(int32(0), ct.grown()-1))}
	}
	var (
		tp     proto.TP
		victim int32
		perm   []int
	)
	switch kind {
	case 2, 3, 9:
		tp = pickTP()
	case 0:
		victim = ct.agents[hegel.Draw(tc, hegel.Integers(0, len(ct.agents)-1))]
	case 5:
		perm = make([]int, len(ct.agents))
		for i := range perm {
			perm[i] = hegel.Draw(tc, hegel.Integers(0, len(ct.agents)-1))
		}
	}
	grow := hegel.Draw(tc, hegel.Integers(int32(1), 3))

	ct.update(func(c *proto.Control) string {
		switch kind {
		case 0:
			if len(c.Advertised) <= 1 || !slices.Contains(c.Advertised, victim) {
				return ""
			}
			c.Advertised = slices.DeleteFunc(slices.Clone(c.Advertised), func(id int32) bool { return id == victim })
			return "agent left Metadata"
		case 1:
			c.Advertised = append([]int32(nil), ct.agents...)
			return "all agents in Metadata"
		case 2:
			if len(c.NoLeader) >= 8 {
				return ""
			}
			c.NoLeader = append(slices.Clone(c.NoLeader), tp)
			return "partition reported with no leader"
		case 3:
			if len(c.StaleLeader) >= 8 {
				return ""
			}
			c.StaleLeader = append(slices.Clone(c.StaleLeader), tp)
			return "partition reported with a leader missing from the broker list"
		case 4:
			c.NoLeader, c.StaleLeader = nil, nil
			return "leaders restored"
		case 5:
			adv := slices.Clone(c.Advertised)
			for i := range adv {
				j := perm[i] % len(adv)
				adv[i], adv[j] = adv[j], adv[i]
			}
			c.Advertised = adv
			return "leaders reassigned"
		case 6:
			for i := range c.Topics {
				if c.Topics[i].Name == proto.GrowTopic && c.Topics[i].Partitions < proto.GrowMaxPartitions {
					c.Topics[i].Partitions = min(proto.GrowMaxPartitions, c.Topics[i].Partitions+grow)
					return "grow topic partitions added"
				}
			}
			return ""
		case 9:
			if len(c.Hidden) >= 8 {
				return ""
			}
			c.Hidden = append(slices.Clone(c.Hidden), tp)
			return "partition left out of Metadata"
		case 10:
			if slices.Contains(c.HiddenTopics, proto.GrowTopic) {
				return ""
			}
			c.HiddenTopics = append(slices.Clone(c.HiddenTopics), proto.GrowTopic)
			return "grow topic left out of Metadata"
		case 11:
			c.Hidden, c.HiddenTopics = nil, nil
			return "Metadata lists every partition again"
		case 7:
			for i := range c.Topics {
				if c.Topics[i].Name == proto.GrowTopic {
					c.Topics[i].ErrorCode = kerr.LeaderNotAvailable.Code
					return "grow topic reports a topic-level error"
				}
			}
			return ""
		default:
			for i := range c.Topics {
				c.Topics[i].ErrorCode = 0
			}
			return "topic-level errors cleared"
		}
	})
}

func (ct *controller) setBehaviour(agent int32, b proto.Behaviour) {
	ct.update(func(c *proto.Control) string {
		agents := make(map[int32]proto.Behaviour, len(c.Agents))
		for k, v := range c.Agents {
			agents[k] = v
		}
		agents[agent] = b
		c.Agents = agents
		return "agent " + itoa(agent) + " is " + b.Name
	})
}

func (ct *controller) healAgents() {
	ct.update(func(c *proto.Control) string {
		agents := make(map[int32]proto.Behaviour, len(ct.agents))
		for _, a := range ct.agents {
			agents[a] = proto.Healthy()
		}
		c.Agents = agents
		return "all agents healthy"
	})
}
