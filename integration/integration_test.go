//go:build integration

// Package integration runs kago against real Kafka brokers in Docker.
//
//	make integration       # single node: TestSingle*
//	make integration-3     # three brokers: TestThree*
//	make integration-sasl  # SASL_SSL listener: TestSASL*
//
// Test data comes from the image's kafka-console-producer.sh.
package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/volnyx/kago"
	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/wire"
)

func brokers() []string {
	if b := os.Getenv("KAGO_BROKERS"); b != "" {
		return strings.Split(b, ",")
	}
	return []string{"localhost:9092"}
}

func docker(t *testing.T, stdin string, args ...string) string {
	t.Helper()
	cmd := exec.Command("docker", args...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %v: %v\n%s", args, err, out)
	}
	return string(out)
}

// kafkaTool runs one of the image's command-line tools. Apache images keep
// them in /opt/kafka/bin with a .sh suffix; the Kafka 2.4 image (Confluent
// Platform 5.4) in /usr/bin without one, and its console producer still takes
// --broker-list (KIP-499 arrived in 2.5): KAGO_LEGACY_TOOLS=1 selects that.
func kafkaTool(t *testing.T, container, stdin, tool string, args ...string) string {
	flag := "--bootstrap-server"
	if legacyTools() && tool == "kafka-console-producer.sh" {
		flag = "--broker-list"
	}
	return docker(t, stdin, append([]string{"exec", "-i", container, toolPath(tool), flag, "localhost:9092"}, args...)...)
}

func legacyTools() bool { return os.Getenv("KAGO_LEGACY_TOOLS") == "1" }

// toolPath is where the image keeps a command-line tool (see kafkaTool).
func toolPath(tool string) string {
	if legacyTools() {
		return "/usr/bin/" + strings.TrimSuffix(tool, ".sh")
	}
	return "/opt/kafka/bin/" + tool
}

// createTopic creates a fresh topic. Topic names are unique per test, so
// --if-not-exists is not needed, and the Kafka 2.4 tool refuses it together
// with --bootstrap-server.
func createTopic(t *testing.T, container, topic string, parts, rf int) {
	kafkaTool(t, container, "", "kafka-topics.sh", "--create", "--topic", topic,
		"--partitions", fmt.Sprint(parts), "--replication-factor", fmt.Sprint(rf))
}

// produce writes values "<prefix>-<i>" through the console producer.
func produce(t *testing.T, container, topic, prefix string, n int) []string {
	var vals []string
	for i := 0; i < n; i++ {
		vals = append(vals, fmt.Sprintf("%s-%d", prefix, i))
	}
	kafkaTool(t, container, strings.Join(vals, "\n")+"\n", "kafka-console-producer.sh", "--topic", topic)
	return vals
}

func uniq(t *testing.T) string {
	// Subtest names contain '/', which topic names may not.
	name := strings.NewReplacer("/", "-").Replace(strings.ToLower(t.Name()))
	return fmt.Sprintf("%s-%d", name, time.Now().UnixNano())
}

type sink struct {
	mu   sync.Mutex
	seen map[string]int
}

func (s *sink) Handle(ctx context.Context, r kago.Record) error {
	s.mu.Lock()
	s.seen[string(r.Value)]++
	s.mu.Unlock()
	return nil
}

// count and get read the sink under its lock: workers write it concurrently.
func (s *sink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen)
}

func (s *sink) get(v string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[v]
}

func (s *sink) covers(vals []string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, v := range vals {
		if s.seen[v] == 0 {
			return false
		}
	}
	return true
}

type run struct {
	c        *kago.Consumer
	cancel   context.CancelFunc
	finished chan struct{}
	err      error
	mu       sync.Mutex
	events   []kago.Event
}

func start(t *testing.T, group, topic string, h kago.Handler, mod func(*kago.Config)) *run {
	t.Helper()
	cfg := kago.Config{Brokers: brokers(), GroupID: group, Topic: topic,
		SessionTimeout: 10 * time.Second, HeartbeatInterval: time.Second, CommitInterval: 500 * time.Millisecond, MaxUnavailable: 2 * time.Minute}
	if mod != nil {
		mod(&cfg)
	}
	c, err := kago.New(cfg, h)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &run{c: c, cancel: cancel, finished: make(chan struct{})}
	go func() {
		for e := range c.Events() {
			r.mu.Lock()
			r.events = append(r.events, e)
			r.mu.Unlock()
		}
	}()
	go func() { r.err = c.Run(ctx); close(r.finished) }()
	t.Cleanup(func() { r.stop(t) })
	return r
}

func (r *run) stop(t *testing.T) error {
	r.cancel()
	select {
	case <-r.finished:
		return r.err
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

func (r *run) saw(k kago.EventKind) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.events {
		if e.Kind == k {
			return true
		}
	}
	return false
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", what)
}

// ---------- single node ----------

const single = "kago-kafka"

func TestSingleConsume(t *testing.T) {
	topic := uniq(t)
	createTopic(t, single, topic, 3, 1)
	vals := produce(t, single, topic, "v", 300)
	s := &sink{seen: map[string]int{}}
	start(t, "g-"+topic, topic, s, nil)
	eventually(t, 60*time.Second, "all records", func() bool { return s.covers(vals) })
}

// Two consumers of different topics share one group ID: the leader assigns
// every member's topic, and both topics are consumed completely.
func TestSingleSharedGroupTwoTopics(t *testing.T) {
	group, a, b := uniq(t), uniq(t)+"-a", uniq(t)+"-b"
	createTopic(t, "kago-kafka", a, 3, 1)
	createTopic(t, "kago-kafka", b, 2, 1)
	va := produce(t, "kago-kafka", a, "a", 30)
	vb := produce(t, "kago-kafka", b, "b", 20)
	sa, sb := &sink{seen: map[string]int{}}, &sink{seen: map[string]int{}}
	start(t, group, a, sa, nil)
	start(t, group, b, sb, nil)
	eventually(t, 60*time.Second, "both topics consumed", func() bool { return sa.covers(va) && sb.covers(vb) })
}

func TestSingleResumeFromSavedOffsets(t *testing.T) {
	topic := uniq(t)
	createTopic(t, single, topic, 3, 1)
	first := produce(t, single, topic, "a", 50)
	s1 := &sink{seen: map[string]int{}}
	r := start(t, "g-"+topic, topic, s1, nil)
	eventually(t, 60*time.Second, "first run", func() bool { return s1.covers(first) })
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	second := produce(t, single, topic, "b", 50)
	s2 := &sink{seen: map[string]int{}}
	start(t, "g-"+topic, topic, s2, nil)
	eventually(t, 60*time.Second, "second run", func() bool { return s2.covers(second) })
	for _, v := range first {
		if s2.get(v) > 0 {
			t.Fatalf("%s re-read after a clean restart", v)
		}
	}
}

func TestSingleResetAfterDeletedData(t *testing.T) {
	topic := uniq(t)
	createTopic(t, single, topic, 1, 1)
	produce(t, single, topic, "old", 20)
	s := &sink{seen: map[string]int{}}
	r := start(t, "g-"+topic, topic, s, nil)
	eventually(t, 60*time.Second, "old records", func() bool { return s.count() == 20 })
	r.stop(t)
	produce(t, single, topic, "gone", 20)
	json := fmt.Sprintf(`{"partitions":[{"topic":"%s","partition":0,"offset":40}],"version":1}`, topic)
	docker(t, json, "exec", "-i", single, "sh", "-c", "cat > /tmp/del.json && "+toolPath("kafka-delete-records.sh")+" --bootstrap-server localhost:9092 --offset-json-file /tmp/del.json")
	fresh := produce(t, single, topic, "new", 5)
	s2 := &sink{seen: map[string]int{}}
	r2 := start(t, "g-"+topic, topic, s2, nil)
	eventually(t, 60*time.Second, "reset to log start", func() bool { return s2.covers(fresh) && r2.saw(kago.OffsetReset) })
	if s2.get("gone-0") > 0 {
		t.Fatal("deleted records must not be delivered")
	}
}

// TestSingleRestart: docker restart kafka mid-stream; the same process carries
// on with no missing records while Events reports the outage and the recovery.
func TestSingleRestart(t *testing.T) {
	topic := uniq(t)
	createTopic(t, single, topic, 3, 1)
	before := produce(t, single, topic, "before", 100)
	s := &sink{seen: map[string]int{}}
	r := start(t, "g-"+topic, topic, s, nil)
	eventually(t, 60*time.Second, "before restart", func() bool { return s.covers(before) })
	docker(t, "", "restart", single)
	eventually(t, 90*time.Second, "outage reported", func() bool { return r.saw(kago.BrokerDown) || r.saw(kago.CoordinatorLost) })
	eventually(t, 120*time.Second, "broker back", func() bool {
		return exec.Command("docker", "exec", single, toolPath("kafka-topics.sh"), "--bootstrap-server", "localhost:9092", "--list").Run() == nil
	})
	after := produce(t, single, topic, "after", 100)
	eventually(t, 120*time.Second, "after restart", func() bool { return s.covers(after) })
	eventually(t, 60*time.Second, "recovery reported", func() bool {
		return (r.saw(kago.BrokerUp) || r.saw(kago.CoordinatorFound)) && r.c.Health().State == kago.Healthy
	})
	select {
	case <-r.finished:
		t.Fatalf("Run returned during the restart: %v", r.err)
	default:
	}
}

// ---------- three brokers ----------

func containerOf(id int32) string { return fmt.Sprintf("kago-kafka-%d", id) }

func snapshot(t *testing.T, topics ...string) (*cluster.Cluster, *cluster.Snapshot) {
	t.Helper()
	cl := cluster.New(cluster.Options{Seeds: brokers(), Topics: topics})
	cl.Start(context.Background())
	t.Cleanup(cl.Close)
	select {
	case <-cl.Ready():
	case <-time.After(30 * time.Second):
		t.Fatal("metadata")
	}
	return cl, cl.Snapshot()
}

func coordinatorOf(t *testing.T, cl *cluster.Cluster, group string) int32 {
	var resp wire.FindCoordinatorResponse
	if err := cl.Do(context.Background(), &wire.FindCoordinatorRequest{CoordinatorKey: group}, &resp); err != nil || resp.ErrorCode != wire.None {
		t.Fatalf("FindCoordinator: %v %v", err, resp.ErrorCode)
	}
	return resp.NodeID
}

func TestThreeKillLeader(t *testing.T) {
	topic := uniq(t)
	createTopic(t, containerOf(1), topic, 6, 3)
	before := produce(t, containerOf(1), topic, "a", 120)
	s := &sink{seen: map[string]int{}}
	r := start(t, "g-"+topic, topic, s, nil)
	eventually(t, 60*time.Second, "before", func() bool { return s.covers(before) })
	cl, snap := snapshot(t, topic)
	coord := coordinatorOf(t, cl, "g-"+topic)
	victim := int32(-1)
	for _, l := range snap.Leaders {
		if l.ID != coord && l.ID >= 0 {
			victim = l.ID
			break
		}
	}
	if victim < 0 {
		t.Skip("every partition led by the coordinator")
	}
	// docker kill is a crash: the broker's sockets die and its leaderships
	// stay in metadata until the controller fences it, so the fetcher's
	// connection fails and BrokerDown is due. (docker stop is a controlled
	// shutdown, covered by TestThreeStopLeaderGracefully.)
	docker(t, "", "kill", containerOf(victim))
	t.Cleanup(func() { exec.Command("docker", "start", containerOf(victim)).Run() })
	alive := containerOf(coord)
	after := produce(t, alive, topic, "b", 120)
	eventually(t, 120*time.Second, "after leader loss", func() bool { return s.covers(after) })
	if !r.saw(kago.BrokerDown) {
		t.Fatal("BrokerDown not reported")
	}
}

// TestThreeStopLeaderGracefully: a controlled shutdown moves leadership away
// before the broker closes its sockets. kago follows the leaders with no
// loss; whether BrokerDown fires depends on timing, so it is not asserted.
func TestThreeStopLeaderGracefully(t *testing.T) {
	topic := uniq(t)
	createTopic(t, containerOf(1), topic, 6, 3)
	before := produce(t, containerOf(1), topic, "a", 120)
	s := &sink{seen: map[string]int{}}
	r := start(t, "g-"+topic, topic, s, nil)
	eventually(t, 60*time.Second, "before", func() bool { return s.covers(before) })
	cl, snap := snapshot(t, topic)
	coord := coordinatorOf(t, cl, "g-"+topic)
	victim := int32(-1)
	for _, l := range snap.Leaders {
		if l.ID != coord && l.ID >= 0 {
			victim = l.ID
			break
		}
	}
	if victim < 0 {
		t.Skip("every partition led by the coordinator")
	}
	docker(t, "", "stop", containerOf(victim))
	t.Cleanup(func() { exec.Command("docker", "start", containerOf(victim)).Run() })
	after := produce(t, containerOf(coord), topic, "b", 120)
	eventually(t, 120*time.Second, "after graceful leader move", func() bool { return s.covers(after) })
	eventually(t, 60*time.Second, "healthy", func() bool { return r.c.Health().State == kago.Healthy })
}

func TestThreeStopCoordinator(t *testing.T) {
	topic := uniq(t)
	createTopic(t, containerOf(1), topic, 6, 3)
	s := &sink{seen: map[string]int{}}
	group := "g-" + topic
	r := start(t, group, topic, s, nil)
	cl, _ := snapshot(t, topic)
	eventually(t, 60*time.Second, "stable", func() bool { return r.c.Health().State == kago.Healthy })
	coord := coordinatorOf(t, cl, group)
	docker(t, "", "stop", containerOf(coord))
	t.Cleanup(func() { exec.Command("docker", "start", containerOf(coord)).Run() })
	other := containerOf(coord%3 + 1)
	vals := produce(t, other, topic, "v", 120)
	eventually(t, 120*time.Second, "consumed through coordinator failover", func() bool { return s.covers(vals) })
	eventually(t, 60*time.Second, "coordinator found again", func() bool { return r.c.Health().Coordinator })
}

func TestThreeBrokerReturns(t *testing.T) {
	// Earlier tests stop or kill brokers and start them again only at their
	// cleanup. A topic created while broker 3 is still rejoining gets no
	// leaders on it, and killing a broker that leads none of kago's
	// partitions rightly reports nothing. So wait for all three first.
	eventually(t, 120*time.Second, "three brokers registered", func() bool {
		cl := cluster.New(cluster.Options{Seeds: brokers()})
		cl.Start(context.Background())
		defer cl.Close()
		select {
		case <-cl.Ready():
		case <-time.After(10 * time.Second):
			return false
		}
		return len(cl.Snapshot().Brokers) == 3
	})
	topic := uniq(t)
	createTopic(t, containerOf(1), topic, 6, 3)
	var snap *cluster.Snapshot
	eventually(t, 30*time.Second, "leaders of the new topic known", func() bool {
		_, snap = snapshot(t, topic) // metadata lags topic creation
		return len(snap.Leaders) == 6
	})
	leads := 0
	for _, l := range snap.Leaders {
		if l.ID == 3 {
			leads++
		}
	}
	if leads == 0 {
		t.Fatalf("broker 3 leads none of %s's partitions: %v", topic, snap.Leaders)
	}
	s := &sink{seen: map[string]int{}}
	r := start(t, "g-"+topic, topic, s, nil)
	eventually(t, 60*time.Second, "stable", func() bool { return r.c.Health().State == kago.Healthy })
	docker(t, "", "kill", containerOf(3)) // a crash, so the outage is visible (see TestThreeKillLeader)
	eventually(t, 120*time.Second, "down seen", func() bool { return r.saw(kago.BrokerDown) || r.c.Health().State != kago.Healthy })
	docker(t, "", "start", containerOf(3))
	eventually(t, 120*time.Second, "broker 3 back", func() bool {
		return exec.Command("docker", "exec", containerOf(3), "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list").Run() == nil
	})
	// Broker 3 rejoins as a follower; it can lead again only once it is back
	// in sync, so retry the preferred election until it takes.
	eventually(t, 120*time.Second, "preferred leaders restored", func() bool {
		cmd := exec.Command("docker", "exec", containerOf(1), "/opt/kafka/bin/kafka-leader-election.sh",
			"--bootstrap-server", "localhost:9092", "--election-type", "preferred", "--all-topic-partitions")
		_ = cmd.Run()
		cl := cluster.New(cluster.Options{Seeds: brokers(), Topics: []string{topic}})
		cl.Start(context.Background())
		defer cl.Close()
		select {
		case <-cl.Ready():
		case <-time.After(10 * time.Second):
			return false
		}
		for _, l := range cl.Snapshot().Leaders {
			if l.ID == 3 {
				return true
			}
		}
		return false
	})
	vals := produce(t, containerOf(1), topic, "v", 120)
	eventually(t, 120*time.Second, "consumed after the broker returned", func() bool { return s.covers(vals) })
	eventually(t, 120*time.Second, "healthy", func() bool { return r.c.Health().State == kago.Healthy })
	if r.saw(kago.BrokerDown) {
		eventually(t, 60*time.Second, "BrokerUp after BrokerDown", func() bool { return r.saw(kago.BrokerUp) })
	}
}

func TestThreeTwoMembersAtLeastOnce(t *testing.T) {
	topic := uniq(t)
	createTopic(t, containerOf(1), topic, 6, 3)
	s := &sink{seen: map[string]int{}}
	group := "g-" + topic
	a := start(t, group, topic, s, nil)
	start(t, group, topic, s, nil)
	all := produce(t, containerOf(1), topic, "a", 300)
	time.Sleep(2 * time.Second)
	a.stop(t) // the other member takes over a's partitions
	all = append(all, produce(t, containerOf(2), topic, "b", 300)...)
	eventually(t, 120*time.Second, "consumed set covers produced set", func() bool { return s.covers(all) })
}

// ---------- SASL_SSL (make integration-sasl) ----------

const secure = "kago-kafka-sasl"

// secureConfig points kago at the SASL_SSL listener with TLS trusting the
// generated test CA. Skipped unless make integration-sasl set the variables.
func secureConfig(t *testing.T, mech kago.SASL) func(*kago.Config) {
	t.Helper()
	addr, caFile := os.Getenv("KAGO_SASL_BROKERS"), os.Getenv("KAGO_CA")
	if addr == "" || caFile == "" {
		t.Skip("run with make integration-sasl")
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("no certificate in " + caFile)
	}
	return func(c *kago.Config) {
		c.Brokers = strings.Split(addr, ",")
		c.TLS = &tls.Config{RootCAs: pool}
		c.SASL = mech
		c.MaxUnavailable = 30 * time.Second
	}
}

func TestSASLSSLConsume(t *testing.T) {
	for name, mech := range map[string]kago.SASL{
		"SCRAM-SHA-512": kago.ScramSHA512("kago", "kago-secret"),
		"PLAIN":         kago.Plain("kago", "kago-secret"),
	} {
		t.Run(name, func(t *testing.T) {
			mod := secureConfig(t, mech)
			topic := uniq(t)
			createTopic(t, secure, topic, 3, 1)
			vals := produce(t, secure, topic, "v", 200)
			s := &sink{seen: map[string]int{}}
			r := start(t, "g-"+topic, topic, s, mod)
			eventually(t, 60*time.Second, "all records over SASL_SSL", func() bool { return s.covers(vals) })
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSASLSSLBadPasswordIsFatal(t *testing.T) {
	mod := secureConfig(t, kago.ScramSHA512("kago", "wrong"))
	topic := uniq(t)
	createTopic(t, secure, topic, 1, 1)
	r := start(t, "g-"+topic, topic, &sink{seen: map[string]int{}}, mod)
	select {
	case <-r.finished:
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not return")
	}
	if !errors.Is(r.err, kago.ErrSASLAuthentication) {
		t.Fatalf("want ErrSASLAuthentication, got %v", r.err)
	}
}
