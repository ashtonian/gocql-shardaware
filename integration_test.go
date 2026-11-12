//go:build integration

// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License.

package shardaware

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	flagHosts     = flag.String("scylla.hosts", "127.0.0.1", "comma separated ScyllaDB contact points, one for every node")
	flagShards    = flag.Int("scylla.shards", 4, "shards of every ScyllaDB node (its --smp)")
	flagMetrics   = flag.String("scylla.metrics", "", "ScyllaDB Prometheus endpoint, e.g. http://127.0.0.1:9180/metrics; metric tests are skipped when empty")
	flagNAT       = flag.Bool("scylla.nat", false, "the driver reaches ScyllaDB through NAT that rewrites source ports, as through Docker Desktop port forwarding")
	flagContainer = flag.String("scylla.container", "", "Docker container of the single ScyllaDB node, which the restart tests restart through docker exec; they are skipped when empty")
	flagReshard   = flag.Int("scylla.reshard", 2, "shards TestIntegrationReshard restarts the node with")
	flagNATPorts  = flag.String("scylla.nat-ports", "19042=29042,19142=29142", "with -scylla.nat, node ports that NAT publishes at other ports, as port=published pairs")
	flagTLSPort   = flag.Int("scylla.tls-port", 9142, "CQL port TestIntegrationTLS enables TLS on; the node's TLS shard-aware port is 19142")
)

const (
	integrationKeyspace = "gocql_shardaware"
	// testKeys is the number of keys of the kv table the routing tests write.
	testKeys = 100
)

// nodeSharding returns the sharding of a node with shards shards and the
// default murmur3_partitioner_ignore_msb_bits.
func nodeSharding(shards int) sharding {
	return sharding{shards: shards, ignoreMSB: 12}
}

func newIntegrationCluster(t *testing.T, shardAware bool) *gocql.ClusterConfig {
	t.Helper()
	cluster := gocql.NewCluster(strings.Split(*flagHosts, ",")...)
	cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy(), gocql.ShuffleReplicas())
	cluster.Timeout = 10 * time.Second
	cluster.ConnectTimeout = 10 * time.Second
	cluster.Logger = gocql.NewLogger(gocql.LogLevelWarn)
	if *flagNAT {
		// The node reports its address inside the NAT; reach it through the
		// contact point instead, at the ports NAT publishes.
		contact := net.ParseIP(cluster.Hosts[0])
		published := natPorts(t)
		cluster.AddressTranslator = gocql.AddressTranslatorFunc(func(_ net.IP, port int) (net.IP, int) {
			if p, ok := published[port]; ok {
				port = p
			}
			return contact, port
		})
	}
	if shardAware {
		require.NoError(t, Configure(cluster))
	}
	return cluster
}

// natPorts parses -scylla.nat-ports.
func natPorts(t *testing.T) map[int]int {
	t.Helper()
	ports := map[int]int{}
	for _, pair := range strings.Split(*flagNATPorts, ",") {
		if pair == "" {
			continue
		}
		port, published, ok := strings.Cut(pair, "=")
		require.True(t, ok, "-scylla.nat-ports pair %q", pair)
		from, err := strconv.Atoi(port)
		require.NoError(t, err)
		to, err := strconv.Atoi(published)
		require.NoError(t, err)
		ports[from] = to
	}
	return ports
}

func newIntegrationSession(t *testing.T, shardAware bool) *gocql.Session {
	t.Helper()
	return openSession(t, newIntegrationCluster(t, shardAware))
}

func openSession(t *testing.T, cluster *gocql.ClusterConfig) *gocql.Session {
	t.Helper()
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	t.Cleanup(session.Close)
	return session
}

func requireSingleNode(t *testing.T) {
	t.Helper()
	if strings.Contains(*flagHosts, ",") {
		t.Skip("requires a single node")
	}
}

var (
	schemaOnce sync.Once
	keyTokens  []int64
)

// createSchema creates the kv table, once, and returns the tokens of the keys
// the routing tests write, 0 to testKeys-1.
func createSchema(t *testing.T) []int64 {
	t.Helper()
	schemaOnce.Do(func() {
		session, err := newIntegrationCluster(t, false).CreateSession()
		require.NoError(t, err)
		defer session.Close()
		for _, stmt := range []string{
			// Tablets keyspaces map tokens to shards per tablet, not by the
			// node's sharding algorithm.
			`CREATE KEYSPACE IF NOT EXISTS ` + integrationKeyspace + ` WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}`,
			`CREATE TABLE IF NOT EXISTS ` + integrationKeyspace + `.kv (k int PRIMARY KEY, v int)`,
		} {
			require.NoError(t, session.Query(stmt).Exec(), stmt)
		}
		for k := 0; k < testKeys; k++ {
			// token() selects from a row, so the key must exist.
			require.NoError(t, session.Query(`INSERT INTO `+integrationKeyspace+`.kv (k, v) VALUES (?, ?)`, k, k).Exec())
			var token int64
			require.NoError(t, session.Query(`SELECT token(k) FROM `+integrationKeyspace+`.kv WHERE k = ?`, k).Scan(&token))
			keyTokens = append(keyTokens, token)
		}
	})
	require.Len(t, keyTokens, testKeys, "schema created")
	return keyTokens
}

type traceIDs struct {
	mu  sync.Mutex
	ids [][]byte
}

func (t *traceIDs) Trace(id []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ids = append(t.ids, id)
}

func (t *traceIDs) only() ([]byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.ids) != 1 {
		return nil, fmt.Errorf("traced %d times", len(t.ids))
	}
	return t.ids[0], nil
}

// nodeShard is a shard of a node, by the node's address.
type nodeShard struct {
	node  string
	shard int
}

// routedShards writes keys with tracing and returns the shard that coordinated
// each write, which is the shard of the connection the write was sent on.
func routedShards(ctx context.Context, session *gocql.Session, keys []int) ([]int, error) {
	routed, err := routedNodeShards(ctx, session, keys)
	if err != nil {
		return nil, err
	}
	shards := make([]int, len(routed))
	for i, r := range routed {
		shards[i] = r.shard
	}
	return shards, nil
}

// routedNodeShards writes keys with tracing and returns the node and shard
// that coordinated each write.
func routedNodeShards(ctx context.Context, session *gocql.Session, keys []int) ([]nodeShard, error) {
	traces := make([][]byte, len(keys))
	for i, k := range keys {
		tracer := &traceIDs{}
		err := session.Query(`INSERT INTO `+integrationKeyspace+`.kv (k, v) VALUES (?, ?)`, k, k).
			WithContext(ctx).Trace(tracer).Exec()
		if err != nil {
			return nil, fmt.Errorf("write key %d: %w", k, err)
		}
		if traces[i], err = tracer.only(); err != nil {
			return nil, fmt.Errorf("write key %d: %w", k, err)
		}
	}
	// The node writes traces in the background, so look them up after the
	// writes rather than waiting for each in turn.
	routed := make([]nodeShard, len(keys))
	for i, trace := range traces {
		r, err := coordinator(ctx, session, trace)
		if err != nil {
			return nil, fmt.Errorf("trace of key %d: %w", keys[i], err)
		}
		routed[i] = r
	}
	return routed, nil
}

// coordinator returns the node and shard that coordinated the traced query,
// waiting for the node to write the trace.
func coordinator(ctx context.Context, session *gocql.Session, traceID []byte) (nodeShard, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		var (
			source net.IP
			thread string
		)
		// system_traces is replicated twice, so on a single node only ONE
		// succeeds; on several, the trace may not have reached the replica
		// read yet.
		err := session.Query(`SELECT source, thread FROM system_traces.events WHERE session_id = ? LIMIT 1`, traceID).
			WithContext(ctx).Consistency(gocql.One).Scan(&source, &thread)
		if err == nil {
			shard, err := parseThreadShard(thread)
			return nodeShard{node: source.String(), shard: shard}, err
		}
		if !errors.Is(err, gocql.ErrNotFound) {
			return nodeShard{}, err
		}
		select {
		case <-ctx.Done():
			return nodeShard{}, fmt.Errorf("trace %x not written: %w", traceID, ctx.Err())
		case <-ticker.C:
		}
	}
}

// parseThreadShard parses a trace event's thread, "shard N" or
// "shard N/<scheduling group>" such as "shard 3/sl:default".
func parseThreadShard(thread string) (int, error) {
	rest, ok := strings.CutPrefix(thread, "shard ")
	if !ok {
		return 0, fmt.Errorf("trace thread %q names no shard", thread)
	}
	digits, _, _ := strings.Cut(rest, "/")
	return strconv.Atoi(digits)
}

// waitForEveryShard waits until writes of a key of every shard of every node
// are coordinated on their shard. Until the session has a connection to a
// shard, it sends that shard's writes over another connection to the shard's
// node, so the session then has a connection to every shard.
func waitForEveryShard(t *testing.T, session *gocql.Session, s sharding, tokens []int64) {
	t.Helper()
	keys := make([]int, len(tokens))
	for k := range keys {
		keys[k] = k
	}
	// probes holds a key of every shard of every node, and want the node and
	// shard each must be coordinated on. They are found from a pass over every
	// key, which may fail while a node restarts, and found again if a probe
	// was routed elsewhere.
	var (
		probes []int
		want   []nodeShard
	)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if probes == nil {
			// The session routes each write to the node that owns its key,
			// whichever connections it has.
			owners, err := routedNodeShards(ctx, session, keys)
			if !assert.NoError(c, err) {
				return
			}
			probes, want = shardProbes(s, tokens, owners)
			if !assert.Len(c, probes, nodes()*s.shards, "test keys owned by every shard of every node: %v", want) {
				probes = nil
				return
			}
		}
		got, err := routedNodeShards(ctx, session, probes)
		if !assert.NoError(c, err) || !assert.Equal(c, want, got, "nodes and shards that coordinated the writes of keys %v", probes) {
			probes = nil
		}
	}, time.Minute, 100*time.Millisecond)
}

// shardProbes returns the first key of every node and shard, given the node
// that owns each key, and the node and shard of each.
func shardProbes(s sharding, tokens []int64, owners []nodeShard) ([]int, []nodeShard) {
	var (
		probes []int
		want   []nodeShard
	)
	probed := map[nodeShard]bool{}
	for k, token := range tokens {
		target := nodeShard{node: owners[k].node, shard: s.shardOf(token)}
		if !probed[target] {
			probed[target] = true
			probes = append(probes, k)
			want = append(want, target)
		}
	}
	return probes, want
}

// nodes returns the number of nodes, one per contact point.
func nodes() int {
	return len(strings.Split(*flagHosts, ","))
}

// assertQueriesRunOnTheirShard writes every test key and checks that the node
// coordinated each write on the shard that owns the key.
func assertQueriesRunOnTheirShard(t *testing.T, session *gocql.Session, s sharding, tokens []int64) {
	t.Helper()
	keys := make([]int, len(tokens))
	want := make([]int, len(tokens))
	for k, token := range tokens {
		keys[k] = k
		want[k] = s.shardOf(token)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	got, err := routedShards(ctx, session, keys)
	require.NoError(t, err)
	assert.Equal(t, want, got, "shards that coordinated the writes of keys 0 to %d", len(keys)-1)
}

type dialedTarget struct {
	hostID      string
	slot, slots int
}

// dialRecorder is a session's Dialer that records the targets of the targeted
// connections it makes.
type dialRecorder struct {
	*Dialer

	mu       sync.Mutex
	targeted map[dialedTarget]int
}

// recordDials makes cluster, configured by Configure, record its targeted
// connections.
func recordDials(t *testing.T, cluster *gocql.ClusterConfig) *dialRecorder {
	t.Helper()
	dialer, ok := cluster.HostDialer.(*Dialer)
	require.True(t, ok, "HostDialer is a *Dialer: %T", cluster.HostDialer)
	recorder := &dialRecorder{Dialer: dialer, targeted: map[dialedTarget]int{}}
	cluster.HostDialer = recorder
	return recorder
}

func (d *dialRecorder) DialHostTarget(ctx context.Context, host *gocql.HostInfo, target gocql.DialTarget) (*gocql.DialedHost, error) {
	dialed, err := d.Dialer.DialHostTarget(ctx, host, target)
	if err == nil && dialed.Targeted {
		d.mu.Lock()
		d.targeted[dialedTarget{hostID: host.HostID(), slot: target.Slot, slots: target.Slots}]++
		d.mu.Unlock()
	}
	return dialed, err
}

func (d *dialRecorder) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	clear(d.targeted)
}

func (d *dialRecorder) targets() map[dialedTarget]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	targets := make(map[dialedTarget]int, len(d.targeted))
	for target, n := range d.targeted {
		targets[target] = n
	}
	return targets
}

// assertTargetedEveryShardOnce checks that the session targeted every shard of
// every node but one, once each. A pool with no connections makes its first
// connection untargeted, and targets the shards it is missing after that.
func assertTargetedEveryShardOnce(t *testing.T, dials *dialRecorder, shards int) {
	t.Helper()
	targets := dials.targets()
	assert.Len(t, targets, nodes()*(shards-1), "targeted connections: %v", targets)
	for target, n := range targets {
		assert.Equal(t, shards, target.slots, "shards of target %+v", target)
		assert.Equal(t, 1, n, "connections targeted at %+v", target)
	}
}

// TestIntegrationQueriesRunOnTheirShard checks that once the session has a
// connection to every shard of every node, the nodes coordinate every query on
// the shard that owns its partition. Through NAT, connections land on random
// shards until every shard has one.
func TestIntegrationQueriesRunOnTheirShard(t *testing.T) {
	tokens := createSchema(t)
	session := newIntegrationSession(t, true)
	s := nodeSharding(*flagShards)
	waitForEveryShard(t, session, s, tokens)
	assertQueriesRunOnTheirShard(t, session, s, tokens)
}

// TestIntegrationTargetingWithNAT checks that targeted connections through
// NAT reach the shard-aware port at the port NAT publishes it at, through the
// session's address translator, and that the session serves queries while NAT
// lands them on other shards.
func TestIntegrationTargetingWithNAT(t *testing.T) {
	if !*flagNAT {
		t.Skip("requires -scylla.nat")
	}
	createSchema(t)
	cluster := newIntegrationCluster(t, true)
	dials := recordDials(t, cluster)
	session := openSession(t, cluster)
	for k := 0; k < testKeys; k++ {
		require.NoError(t, session.Query(`INSERT INTO `+integrationKeyspace+`.kv (k, v) VALUES (?, ?)`, k, k).Exec())
	}
	assert.NotEmpty(t, dials.targets(), "targeted connections reached the published shard-aware port")
}

// crossShardOps returns the node's count of operations a replica forwarded to
// another shard.
func crossShardOps(t *testing.T) float64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, *flagMetrics, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	var total float64
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "scylla_storage_proxy_replica_cross_shard_ops") {
			continue
		}
		fields := strings.Fields(line)
		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		require.NoError(t, err, line)
		total += value
	}
	require.NoError(t, scanner.Err())
	return total
}

// TestIntegrationCrossShardOps measures the node's cross-shard operations for
// the same writes with and without shard awareness.
func TestIntegrationCrossShardOps(t *testing.T) {
	if *flagMetrics == "" {
		t.Skip("requires -scylla.metrics")
	}
	if *flagNAT {
		t.Skip("connections land on random shards through NAT")
	}
	requireSingleNode(t)
	tokens := createSchema(t)

	measure := func(shardAware bool) float64 {
		session := newIntegrationSession(t, shardAware)
		if shardAware {
			waitForEveryShard(t, session, nodeSharding(*flagShards), tokens)
		}
		before := crossShardOps(t)
		for k := 0; k < 2000; k++ {
			require.NoError(t, session.Query(`INSERT INTO `+integrationKeyspace+`.kv (k, v) VALUES (?, ?)`, k, k).Exec())
		}
		return crossShardOps(t) - before
	}

	unaware := measure(false)
	aware := measure(true)
	t.Logf("cross-shard operations for 2000 writes: %v without shard awareness, %v with", unaware, aware)
	assert.Greater(t, unaware, 0.0, "writes without shard awareness hop shards")
	assert.Less(t, aware, unaware/20, fmt.Sprintf("shard awareness removes cross-shard hops (%v vs %v)", aware, unaware))
}

// TestIntegrationTargetsEveryShardOnce opens sessions in parallel and checks
// that each of them targets every shard once. The sessions compete for the
// source ports that select each shard.
func TestIntegrationTargetsEveryShardOnce(t *testing.T) {
	if *flagNAT {
		t.Skip("targeted connections land on random shards through NAT")
	}
	tokens := createSchema(t)
	s := nodeSharding(*flagShards)
	for i := 0; i < 10; i++ {
		t.Run(fmt.Sprintf("session %d", i), func(t *testing.T) {
			t.Parallel()
			cluster := newIntegrationCluster(t, true)
			dials := recordDials(t, cluster)
			session := openSession(t, cluster)
			waitForEveryShard(t, session, s, tokens)
			assertTargetedEveryShardOnce(t, dials, s.shards)
		})
	}
}

// scyllaNode is the Docker container of the single ScyllaDB node. ScyllaDB is
// restarted inside the container with supervisorctl, as the image documents,
// so the node keeps its address, data and host ID.
type scyllaNode struct{ container string }

func requireNode(t *testing.T) scyllaNode {
	t.Helper()
	requireSingleNode(t)
	if *flagContainer == "" {
		t.Skip("requires -scylla.container")
	}
	return scyllaNode{container: *flagContainer}
}

// exec runs args in the container with stdin, and returns their output.
func (n scyllaNode) exec(ctx context.Context, stdin string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", append([]string{"exec", "-i", n.container}, args...)...)
	cmd.Stdin = strings.NewReader(stdin)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker exec %s %s: %w: %s", n.container, strings.Join(args, " "), err, out)
	}
	return string(out), nil
}

// logs returns the last lines of the container's log.
func (n scyllaNode) logs() string {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "logs", "--tail", "80", n.container).CombinedOutput()
	if err != nil {
		return fmt.Sprintf("docker logs %s: %v: %s", n.container, err, out)
	}
	return string(out)
}

func (n scyllaNode) mustExec(t *testing.T, stdin string, args ...string) string {
	t.Helper()
	// Stopping ScyllaDB waits for it to drain.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	out, err := n.exec(ctx, stdin, args...)
	require.NoError(t, err)
	return out
}

// restart stops ScyllaDB, calls whileStopped, starts ScyllaDB and waits until
// it serves CQL.
func (n scyllaNode) restart(t *testing.T, whileStopped func()) {
	t.Helper()
	n.mustExec(t, "", "supervisorctl", "stop", "scylla")
	whileStopped()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if _, err := n.exec(ctx, "", "supervisorctl", "start", "scylla"); err != nil {
		t.Fatalf("%v\nlast lines of the container's log:\n%s", err, n.logs())
	}
	ok := assert.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := n.exec(ctx, "", "cqlsh", "-e", "SELECT now() FROM system.local")
		return err == nil
	}, 3*time.Minute, time.Second, "ScyllaDB serves CQL after the restart")
	if !ok {
		// supervisorctl status exits non-zero unless the program runs, so its
		// error holds the status.
		status, err := n.exec(ctx, "", "supervisorctl", "status", "scylla")
		t.Fatalf("supervisorctl status: %s %v\nlast lines of the container's log:\n%s", status, err, n.logs())
	}
}

// dockerConf holds the arguments ScyllaDB starts with, --smp among them. The
// image's entrypoint writes it from the container's command every time the
// container starts.
const dockerConf = "/etc/scylla.d/docker.conf"

var smpArg = regexp.MustCompile(`--smp[= ]\d+`)

func (n scyllaNode) conf(t *testing.T) string {
	t.Helper()
	return n.mustExec(t, "", "cat", dockerConf)
}

func (n scyllaNode) setConf(t *testing.T, conf string) {
	t.Helper()
	n.mustExec(t, conf, "sh", "-c", "cat > "+dockerConf)
}

// restartWithShards restarts ScyllaDB with shards shards, calling whileStopped
// while it is stopped.
func (n scyllaNode) restartWithShards(t *testing.T, shards int, whileStopped func()) {
	t.Helper()
	conf := n.conf(t)
	require.Regexp(t, smpArg, conf, "%s sets the shards ScyllaDB starts with", dockerConf)
	n.restart(t, func() {
		n.setConf(t, smpArg.ReplaceAllString(conf, "--smp "+strconv.Itoa(shards)))
		whileStopped()
	})
}

// restoreShardsOnCleanup restarts ScyllaDB with the shards it has now when the
// test ends, if the test changed them.
func (n scyllaNode) restoreShardsOnCleanup(t *testing.T) {
	t.Helper()
	conf := n.conf(t)
	t.Cleanup(func() {
		if n.conf(t) != conf {
			n.restart(t, func() { n.setConf(t, conf) })
		}
	})
}

// keepHostUp never convicts a host, so a session keeps the pool of a host that
// restarts, with the layout it had before the restart.
type keepHostUp struct{}

func (keepHostUp) AddFailure(error, *gocql.HostInfo) bool { return false }
func (keepHostUp) Reset(*gocql.HostInfo)                  {}

// hostDowns counts the times a session marks a host down.
type hostDowns struct{ n atomic.Int32 }

func (*hostDowns) OnHostUp(gocql.HostUpEvent)       {}
func (d *hostDowns) OnHostDown(gocql.HostDownEvent) { d.n.Add(1) }

// restartingSession is a session that recovers from a restart of the node in
// one of the two ways a session can.
type restartingSession struct {
	name         string
	session      *gocql.Session
	dials        *dialRecorder
	downs        *hostDowns
	wantHostDown bool
}

// newRestartingSessions opens a session for each way of recovering from a
// restart of the node. By default a session marks the host down when its pool
// cannot reconnect, and builds a new pool once the host is back. With a
// conviction policy that keeps the host up, it refills the existing pool.
func newRestartingSessions(t *testing.T) []restartingSession {
	t.Helper()
	recoveries := []struct {
		name       string
		conviction gocql.ConvictionPolicy
		hostDown   bool
	}{
		{name: "new pool", conviction: &gocql.SimpleConvictionPolicy{}, hostDown: true},
		{name: "existing pool", conviction: keepHostUp{}, hostDown: false},
	}
	sessions := make([]restartingSession, 0, len(recoveries))
	for _, r := range recoveries {
		cluster := newIntegrationCluster(t, true)
		cluster.ConvictionPolicy = r.conviction
		// Reconnect a host marked down within a second of it coming back,
		// rather than a minute.
		cluster.ReconnectInterval = time.Second
		downs := &hostDowns{}
		cluster.Metadata.HostListener.HostStateChangeListener = downs
		dials := recordDials(t, cluster)
		sessions = append(sessions, restartingSession{
			name:         r.name,
			session:      openSession(t, cluster),
			dials:        dials,
			downs:        downs,
			wantHostDown: r.hostDown,
		})
	}
	return sessions
}

// assertRecovered checks that every session reconnected to every shard of the
// node, targeting each shard once, and routes queries to their shard.
func assertRecovered(t *testing.T, sessions []restartingSession, s sharding, tokens []int64) {
	t.Helper()
	for _, rs := range sessions {
		t.Run(rs.name, func(t *testing.T) {
			waitForEveryShard(t, rs.session, s, tokens)
			assertQueriesRunOnTheirShard(t, rs.session, s, tokens)
			assert.Equal(t, rs.wantHostDown, rs.downs.n.Load() > 0, "host marked down")
			if !*flagNAT {
				assertTargetedEveryShardOnce(t, rs.dials, s.shards)
			}
		})
	}
}

func resetDials(sessions []restartingSession) {
	for _, rs := range sessions {
		rs.dials.reset()
	}
}

// TestIntegrationRestart restarts the node and checks that sessions reconnect
// to every shard and route queries to their shard again.
func TestIntegrationRestart(t *testing.T) {
	node := requireNode(t)
	tokens := createSchema(t)
	s := nodeSharding(*flagShards)
	sessions := newRestartingSessions(t)
	for _, rs := range sessions {
		waitForEveryShard(t, rs.session, s, tokens)
	}

	node.restart(t, func() { resetDials(sessions) })

	assertRecovered(t, sessions, s, tokens)
}

// TestIntegrationReshard restarts the node with another number of shards and
// checks that sessions connect to the node's new shards and route queries by
// them.
func TestIntegrationReshard(t *testing.T) {
	node := requireNode(t)
	require.NotEqual(t, *flagShards, *flagReshard, "-scylla.reshard must differ from -scylla.shards")
	tokens := createSchema(t)
	// Registered before the sessions, so they are closed before the restore.
	node.restoreShardsOnCleanup(t)
	sessions := newRestartingSessions(t)
	for _, rs := range sessions {
		waitForEveryShard(t, rs.session, nodeSharding(*flagShards), tokens)
	}

	node.restartWithShards(t, *flagReshard, func() { resetDials(sessions) })

	assertRecovered(t, sessions, nodeSharding(*flagReshard), tokens)
}

// scyllaYAML is the configuration file of the node.
const scyllaYAML = "/etc/scylla/scylla.yaml"

// clientTLS returns the configuration that TestIntegrationTLS appends to
// scylla.yaml: TLS on separate ports, next to the plaintext ones.
func clientTLS(tlsPort int) string {
	return fmt.Sprintf(`
client_encryption_options:
  enabled: true
  certificate: /etc/scylla/tls/node.crt
  keyfile: /etc/scylla/tls/node.key
native_transport_port_ssl: %d
native_shard_aware_transport_port_ssl: 19142
`, tlsPort)
}

// enableTLS restarts ScyllaDB with client encryption on tlsPort and its TLS
// shard-aware port, using certPEM and keyPEM, and restores its configuration
// when the test ends.
func (n scyllaNode) enableTLS(t *testing.T, tlsPort int, certPEM, keyPEM []byte) {
	t.Helper()
	conf := n.mustExec(t, "", "cat", scyllaYAML)
	require.NotRegexp(t, regexp.MustCompile(`(?m)^client_encryption_options:`), conf, "%s already configures client encryption", scyllaYAML)
	t.Cleanup(func() {
		n.restart(t, func() { n.mustExec(t, conf, "sh", "-c", "cat > "+scyllaYAML) })
	})
	n.restart(t, func() {
		n.mustExec(t, "", "mkdir", "-p", "/etc/scylla/tls")
		n.mustExec(t, string(certPEM), "sh", "-c", "cat > /etc/scylla/tls/node.crt")
		n.mustExec(t, string(keyPEM), "sh", "-c", "cat > /etc/scylla/tls/node.key")
		n.mustExec(t, conf+clientTLS(tlsPort), "sh", "-c", "cat > "+scyllaYAML)
	})
}

// tlsServerName is the name the node's test certificate is issued for.
const tlsServerName = "scylla"

// newTestCertificate returns a pool holding a new CA, and a certificate and key
// for tlsServerName that the CA issued, in PEM.
func newTestCertificate(t *testing.T) (*x509.CertPool, []byte, []byte) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "gocql-shardaware test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	ca, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: tlsServerName},
		DNSNames:     []string{tlsServerName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return pool,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

// TestIntegrationTLS enables client encryption on the node and checks that a
// session connects to every shard through the TLS shard-aware port, and
// routes queries to the shard that owns their partition.
func TestIntegrationTLS(t *testing.T) {
	node := requireNode(t)
	tokens := createSchema(t)
	roots, certPEM, keyPEM := newTestCertificate(t)
	node.enableTLS(t, *flagTLSPort, certPEM, keyPEM)

	cluster := newIntegrationCluster(t, false)
	cluster.Port = *flagTLSPort
	require.NoError(t, Configure(cluster, WithTLSConfig(&tls.Config{RootCAs: roots, ServerName: tlsServerName})))
	dials := recordDials(t, cluster)
	session := openSession(t, cluster)
	s := nodeSharding(*flagShards)

	waitForEveryShard(t, session, s, tokens)
	assertQueriesRunOnTheirShard(t, session, s, tokens)
	if *flagNAT {
		assert.NotEmpty(t, dials.targets(), "targeted connections reached the published TLS shard-aware port")
	} else {
		assertTargetedEveryShardOnce(t, dials, s.shards)
	}
}

// TestIntegrationTabletKeyspace writes to a keyspace that uses tablets, whose
// partitions a node assigns to shards per tablet rather than by its sharding
// algorithm, so routing by token does not reach their shard. The writes must
// succeed; the cross-shard operations they cause are logged.
func TestIntegrationTabletKeyspace(t *testing.T) {
	requireSingleNode(t)
	session := newIntegrationSession(t, true)
	const keyspace = integrationKeyspace + "_tablets"
	// ScyllaDB refuses to start with fewer shards while a tablets keyspace
	// exists, which TestIntegrationReshard does.
	t.Cleanup(func() {
		assert.NoError(t, session.Query(`DROP KEYSPACE IF EXISTS `+keyspace).Exec())
	})
	for _, stmt := range []string{
		`CREATE KEYSPACE IF NOT EXISTS ` + keyspace + ` WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}`,
		`CREATE TABLE IF NOT EXISTS ` + keyspace + `.kv (k int PRIMARY KEY, v int)`,
	} {
		require.NoError(t, session.Query(stmt).Exec(), stmt)
	}

	var before float64
	if *flagMetrics != "" {
		before = crossShardOps(t)
	}
	for k := 0; k < 2000; k++ {
		require.NoError(t, session.Query(`INSERT INTO `+keyspace+`.kv (k, v) VALUES (?, ?)`, k, k).Exec())
	}
	if *flagMetrics != "" {
		t.Logf("cross-shard operations for 2000 writes to a tablets keyspace: %v", crossShardOps(t)-before)
	}
}
