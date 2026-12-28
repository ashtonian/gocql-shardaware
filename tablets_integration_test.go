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

//go:build integration

package shardaware

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	tabletKeyspace = integrationKeyspace + "_tablets"
	insertTabletKV = `INSERT INTO ` + tabletKeyspace + `.kv (k, v) VALUES (?, ?)`
	// minTablets is the number of tablets of the kv table: more than the
	// shards of the test clusters, so every shard owns some.
	minTablets = 32
)

// createTabletSchema creates a kv table with tablets, each with one replica.
// It returns the tokens of the keys 0 to testKeys-1, and drops the keyspace
// when the test ends: ScyllaDB refuses to start with fewer shards while it
// exists, which TestIntegrationReshard does.
func createTabletSchema(t *testing.T) []int64 {
	t.Helper()
	tokens := createSchema(t)
	t.Cleanup(func() {
		execSchema(t, `DROP KEYSPACE IF EXISTS `+tabletKeyspace)
	})
	createTable := fmt.Sprintf(`CREATE TABLE %s.kv (k int PRIMARY KEY, v int) WITH tablets = {'min_tablet_count': %d}`,
		tabletKeyspace, minTablets)
	execSchema(t,
		`DROP KEYSPACE IF EXISTS `+tabletKeyspace,
		`CREATE KEYSPACE `+tabletKeyspace+` WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}`,
		createTable,
	)
	return tokens
}

// placedTablet is a tablet as the nodes place it.
type placedTablet struct {
	lastToken int64
	replicas  []nodeShard
}

// tabletReplica is a replica as system.tablets stores it.
type tabletReplica struct {
	HostID gocql.UUID
	Shard  int
}

// placedTablets returns the tablets of the kv table in token order, from the
// table the nodes keep them in. It fails while a tablet moves.
func placedTablets(ctx context.Context, session *gocql.Session) ([]placedTablet, error) {
	nodeOf := map[string]string{}
	for _, host := range session.GetHosts() {
		nodeOf[host.HostID()] = host.ConnectAddress().String()
	}
	var tableID gocql.UUID
	err := session.Query(`SELECT id FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'kv'`, tabletKeyspace).
		Consistency(gocql.One).ScanContext(ctx, &tableID)
	if err != nil {
		err = fmt.Errorf("table ID: %w", err)
		return nil, err
	}
	var (
		tablets   []placedTablet
		lastToken int64
		replicas  []tabletReplica
		stage     *string
	)
	iter := session.Query(`SELECT last_token, replicas, stage FROM system.tablets WHERE table_id = ?`, tableID).
		Consistency(gocql.One).IterContext(ctx)
	for iter.Scan(&lastToken, &replicas, &stage) {
		if stage != nil {
			_ = iter.Close()
			err = fmt.Errorf("tablet %d is moving: replicas %v", lastToken, replicas)
			return nil, err
		}
		placed := placedTablet{lastToken: lastToken}
		for _, replica := range replicas {
			node := nodeOf[replica.HostID.String()]
			placed.replicas = append(placed.replicas, nodeShard{node: node, shard: replica.Shard})
		}
		tablets = append(tablets, placed)
	}
	err = iter.Close()
	if err != nil {
		err = fmt.Errorf("tablets: %w", err)
		return nil, err
	}
	return tablets, nil
}

// ownersOf returns the replicas of each token.
func ownersOf(tablets []placedTablet, tokens []int64) [][]nodeShard {
	owners := make([][]nodeShard, len(tokens))
	for i, token := range tokens {
		for _, tablet := range tablets {
			if token <= tablet.lastToken {
				owners[i] = tablet.replicas
				break
			}
		}
	}
	return owners
}

// placement is how many tablets the nodes are to place the kv table in, at
// least, and with how many replicas each.
type placement struct {
	tablets  int
	replicas int
}

// waitForPlacedTablets waits until the nodes have placed the kv table as wanted
// and no tablet moves, and returns the replicas of each token.
func waitForPlacedTablets(t *testing.T, session *gocql.Session, tokens []int64, want placement) [][]nodeShard {
	t.Helper()
	var owners [][]nodeShard
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		tablets, err := placedTablets(ctx, session)
		if !assert.NoError(c, err) {
			return
		}
		assert.GreaterOrEqual(c, len(tablets), want.tablets)
		for _, tablet := range tablets {
			assert.Len(c, tablet.replicas, want.replicas)
		}
		owners = ownersOf(tablets, tokens)
	}, 3*time.Minute, 200*time.Millisecond)
	return owners
}

// misrouted counts the writes that a node or shard other than a replica
// coordinated.
type misrouted struct {
	nodes  int
	shards int
}

func countMisrouted(owners [][]nodeShard, coordinators []nodeShard) misrouted {
	var m misrouted
	for i, replicas := range owners {
		coordinated := coordinators[i]
		if slices.Contains(replicas, coordinated) {
			continue
		}
		onReplica := slices.ContainsFunc(replicas, func(replica nodeShard) bool { return replica.node == coordinated.node })
		if onReplica {
			m.shards++
		} else {
			m.nodes++
		}
	}
	return m
}

// writeTablets writes every test key and returns the writes that were not
// coordinated by a replica of their tablet.
func writeTablets(t *testing.T, session *gocql.Session, owners [][]nodeShard) misrouted {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	keys := make([]int, len(owners))
	for k := range keys {
		keys[k] = k
	}
	coordinators, err := routedStatementShards(ctx, session, insertTabletKV, keys)
	require.NoError(t, err)
	m := countMisrouted(owners, coordinators)
	return m
}

// TestIntegrationTabletRouting checks that once the session has written to
// every tablet, the replica of a tablet coordinates every write to it, on the
// shard that owns the tablet.
func TestIntegrationTabletRouting(t *testing.T) {
	if *flagNAT {
		t.Skip("the nodes' addresses are not the session's through NAT")
	}
	tokens := createTabletSchema(t)
	session := newIntegrationSession(t, true)
	s := nodeSharding(*flagShards)
	waitForEveryShard(t, session, s, tokens)

	want := placement{tablets: minTablets, replicas: 1}
	owners := waitForPlacedTablets(t, session, tokens, want)
	cold := writeTablets(t, session, owners)
	warm := writeTablets(t, session, owners)
	t.Logf("of %d writes, to the wrong node and to the wrong shard of the right node: %+v at first, %+v after", len(owners), cold, warm)

	ownersAfter := waitForPlacedTablets(t, session, tokens, want)
	require.Equal(t, owners, ownersAfter, "no tablet moved during the test")
	assert.Equal(t, misrouted{}, warm)
}

// waitForRoutedTablets writes every test key until a replica coordinates each
// write, and the session knows no tablet with other replicas than it has.
func waitForRoutedTablets(t *testing.T, session *gocql.Session, router *tabletRouter, tokens []int64, want placement) {
	t.Helper()
	const maxPasses = 20
	var passes []misrouted
	for len(passes) < maxPasses {
		owners := waitForPlacedTablets(t, session, tokens, want)
		m := writeTablets(t, session, owners)
		passes = append(passes, m)
		outdated := 0
		for _, token := range tokens {
			known := router.LocateReplicas(gocql.ReplicaRequest{Keyspace: tabletKeyspace, Table: "kv", Token: token})
			if known.Hosts != nil && len(known.Hosts) != want.replicas {
				outdated++
			}
		}
		ownersAfter := waitForPlacedTablets(t, session, tokens, want)
		unchanged := assert.ObjectsAreEqual(owners, ownersAfter)
		if unchanged && m == (misrouted{}) && outdated == 0 {
			t.Logf("misrouted of %d writes, pass by pass: %+v", len(tokens), passes)
			return
		}
	}
	require.Fail(t, "writes are still misrouted", "pass by pass: %+v", passes)
}

// callAPI calls an operation of a node's REST API.
func callAPI(t *testing.T, node, operation string, params url.Values) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	address := net.JoinHostPort(node, strconv.Itoa(*flagAPIPort))
	target := url.URL{Scheme: "http", Host: address, Path: "/storage_service/" + operation, RawQuery: params.Encode()}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s: %s", operation, body)
}

// moveTablet moves the only replica of the tablet of token.
func moveTablet(t *testing.T, session *gocql.Session, token int64, from, to nodeShard) {
	t.Helper()
	idOf := map[string]string{}
	for _, host := range session.GetHosts() {
		idOf[host.ConnectAddress().String()] = host.HostID()
	}
	params := url.Values{
		"ks": {tabletKeyspace}, "table": {"kv"}, "token": {strconv.FormatInt(token, 10)},
		"src_host": {idOf[from.node]}, "src_shard": {strconv.Itoa(from.shard)},
		"dst_host": {idOf[to.node]}, "dst_shard": {strconv.Itoa(to.shard)},
	}
	callAPI(t, from.node, "tablets/move", params)
}

// TestIntegrationTabletChanges changes the tablets of a table a session writes
// to, and checks that the session follows.
func TestIntegrationTabletChanges(t *testing.T) {
	if *flagAPIPort == 0 || nodes() < 3 {
		t.Skip("requires three nodes and -scylla.api-port")
	}
	tokens := createTabletSchema(t)
	cluster := newIntegrationCluster(t, true)
	router, ok := cluster.PoolConfig.ReplicaLocator.(*tabletRouter)
	require.True(t, ok)
	session := openSession(t, cluster)
	s := nodeSharding(*flagShards)
	waitForEveryShard(t, session, s, tokens)
	placed := placement{tablets: minTablets, replicas: 1}
	waitForRoutedTablets(t, session, router, tokens, placed)

	t.Run("moved", func(t *testing.T) {
		anyNode := strings.Split(*flagHosts, ",")[0]
		callAPI(t, anyNode, "tablets/balancing", url.Values{"enabled": {"false"}})
		t.Cleanup(func() {
			callAPI(t, anyNode, "tablets/balancing", url.Values{"enabled": {"true"}})
		})
		owners := waitForPlacedTablets(t, session, tokens, placed)
		from := owners[0][0]
		toShard := nodeShard{node: from.node, shard: (from.shard + 1) % *flagShards}
		moveTablet(t, session, tokens[0], from, toShard)

		// Another tablet, to another node.
		other := slices.IndexFunc(owners, func(replicas []nodeShard) bool { return replicas[0].node != from.node })
		require.GreaterOrEqual(t, other, 0)
		moveTablet(t, session, tokens[other], owners[other][0], toShard)

		moved := waitForPlacedTablets(t, session, tokens, placed)
		require.Equal(t, toShard, moved[0][0])
		require.Equal(t, toShard, moved[other][0])
		first := writeTablets(t, session, moved)
		second := writeTablets(t, session, moved)
		t.Logf("misrouted after two moves: %+v, then %+v", first, second)
		assert.Equal(t, misrouted{nodes: 1, shards: 1}, first, "one write to each moved tablet")
		assert.Equal(t, misrouted{}, second)
	})

	t.Run("split", func(t *testing.T) {
		placed.tablets = 2 * minTablets
		alter := fmt.Sprintf(`ALTER TABLE %s.kv WITH tablets = {'min_tablet_count': %d}`, tabletKeyspace, placed.tablets)
		execSchema(t, alter)
		waitForRoutedTablets(t, session, router, tokens, placed)
	})

	t.Run("replication factor raised", func(t *testing.T) {
		placed.replicas = 2
		// ScyllaDB takes a new replication factor per datacenter only.
		datacenter := session.GetHosts()[0].DataCenter()
		alter := fmt.Sprintf(`ALTER KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', '%s': %d}`, tabletKeyspace, datacenter, placed.replicas)
		execSchema(t, alter)
		waitForRoutedTablets(t, session, router, tokens, placed)
	})

	t.Run("table recreated", func(t *testing.T) {
		placed.tablets = minTablets
		create := fmt.Sprintf(`CREATE TABLE %s.kv (k int PRIMARY KEY, v int) WITH tablets = {'min_tablet_count': %d}`, tabletKeyspace, minTablets)
		execSchema(t, `DROP TABLE `+tabletKeyspace+`.kv`, create)
		waitForRoutedTablets(t, session, router, tokens, placed)
	})

	t.Run("node removed", func(t *testing.T) {
		if !*flagDecommission {
			t.Skip("requires -scylla.decommission, which leaves the cluster with a node less")
		}
		hosts := session.GetHosts()
		removed := hosts[len(hosts)-1]
		removedID, err := gocql.ParseUUID(removed.HostID())
		require.NoError(t, err)
		callAPI(t, removed.ConnectAddress().String(), "decommission", nil)
		namesRemoved := func() bool {
			for _, token := range tokens {
				known := router.LocateReplicas(gocql.ReplicaRequest{Keyspace: tabletKeyspace, Table: "kv", Token: token})
				if slices.Contains(known.Hosts, removedID) {
					return true
				}
			}
			return false
		}
		// The nodes notify the session of the removal some time after it.
		require.Eventually(t, func() bool { return !namesRemoved() }, time.Minute, 100*time.Millisecond)
		waitForRoutedTablets(t, session, router, tokens, placed)
		assert.False(t, namesRemoved())
	})
}

// TestIntegrationTabletCrossShardOps measures the node's cross-shard operations
// for writes to a table that uses tablets, once the session knows its tablets.
func TestIntegrationTabletCrossShardOps(t *testing.T) {
	if *flagMetrics == "" {
		t.Skip("requires -scylla.metrics")
	}
	if *flagNAT {
		t.Skip("connections land on random shards through NAT")
	}
	requireSingleNode(t)
	tokens := createTabletSchema(t)
	session := newIntegrationSession(t, true)
	s := nodeSharding(*flagShards)
	waitForEveryShard(t, session, s, tokens)

	measure := func() float64 {
		before := crossShardOps(t)
		for k := 0; k < measuredWrites; k++ {
			err := session.Query(insertTabletKV, k, k).Exec()
			require.NoError(t, err)
		}
		after := crossShardOps(t)
		crossed := after - before
		return crossed
	}
	cold := measure()
	warm := measure()
	t.Logf("cross-shard operations for %d writes to a table with tablets: %v at first, %v after", measuredWrites, cold, warm)
	const limit = measuredWrites / 100
	assert.Less(t, warm, float64(limit))
}
