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
	"flag"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	flagHosts   = flag.String("scylla.hosts", "127.0.0.1", "comma separated ScyllaDB contact points")
	flagShards  = flag.Int("scylla.shards", 4, "shards of every ScyllaDB node (its --smp)")
	flagMetrics = flag.String("scylla.metrics", "", "ScyllaDB Prometheus endpoint, e.g. http://127.0.0.1:9180/metrics; metric tests are skipped when empty")
	flagNAT     = flag.Bool("scylla.nat", false, "the driver reaches ScyllaDB through NAT that rewrites source ports, as through Docker Desktop port forwarding")
)

const integrationKeyspace = "gocql_shardaware"

func newIntegrationCluster(t *testing.T, shardAware bool) *gocql.ClusterConfig {
	t.Helper()
	cluster := gocql.NewCluster(strings.Split(*flagHosts, ",")...)
	cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy(), gocql.ShuffleReplicas())
	cluster.Timeout = 10 * time.Second
	cluster.ConnectTimeout = 10 * time.Second
	cluster.Logger = gocql.NewLogger(gocql.LogLevelWarn)
	if *flagNAT {
		// The node reports its address inside the NAT; reach it through the
		// contact point instead.
		contact := net.ParseIP(cluster.Hosts[0])
		cluster.AddressTranslator = gocql.AddressTranslatorFunc(func(_ net.IP, port int) (net.IP, int) {
			return contact, port
		})
	}
	if shardAware {
		require.NoError(t, Configure(cluster))
	}
	return cluster
}

func newIntegrationSession(t *testing.T, shardAware bool) *gocql.Session {
	t.Helper()
	session, err := newIntegrationCluster(t, shardAware).CreateSession()
	require.NoError(t, err)
	t.Cleanup(session.Close)
	return session
}

var schemaOnce sync.Once

func createSchema(t *testing.T) {
	t.Helper()
	schemaOnce.Do(func() {
		session := newIntegrationSession(t, false)
		for _, stmt := range []string{
			// Tablets keyspaces map tokens to shards per tablet, not by the
			// node's sharding algorithm.
			`CREATE KEYSPACE IF NOT EXISTS ` + integrationKeyspace + ` WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}`,
			`CREATE TABLE IF NOT EXISTS ` + integrationKeyspace + `.kv (k int PRIMARY KEY, v int)`,
		} {
			require.NoError(t, session.Query(stmt).Exec(), stmt)
		}
	})
}

// clientShards returns how many client connections every shard of the node
// serves. The test node serves only the tests' sessions.
func clientShards(t *testing.T, session *gocql.Session) map[int]int {
	t.Helper()
	iter := session.Query(`SELECT shard_id FROM system.clients`).Iter()
	var (
		shard  int
		shards = map[int]int{}
	)
	for iter.Scan(&shard) {
		shards[shard]++
	}
	require.NoError(t, iter.Close())
	return shards
}

// waitForEveryShard waits until every shard of a single node serves a client
// connection.
func waitForEveryShard(t *testing.T, session *gocql.Session) {
	t.Helper()
	var shards map[int]int
	require.Eventually(t, func() bool {
		shards = clientShards(t, session)
		for shard := 0; shard < *flagShards; shard++ {
			if shards[shard] == 0 {
				return false
			}
		}
		return true
	}, 30*time.Second, 100*time.Millisecond, "every shard serves a connection: %v", shards)
}

// TestIntegrationEveryShardHasAConnection checks with the node that the pool
// holds a connection to every shard.
func TestIntegrationEveryShardHasAConnection(t *testing.T) {
	if strings.Contains(*flagHosts, ",") {
		t.Skip("counts connections of a single node")
	}
	waitForEveryShard(t, newIntegrationSession(t, true))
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

// coordinatorShard returns the shard that coordinated the traced query.
func coordinatorShard(t *testing.T, session *gocql.Session, traceID []byte) (int, bool) {
	t.Helper()
	var thread string
	// system_traces is replicated twice, so on a single node only ONE succeeds.
	err := session.Query(`SELECT thread FROM system_traces.events WHERE session_id = ? LIMIT 1`, traceID).
		Consistency(gocql.One).Scan(&thread)
	if err != nil {
		return 0, false
	}
	// thread is "shard N" or "shard N/<scheduling group>", e.g. "shard 3/sl:default".
	rest, ok := strings.CutPrefix(thread, "shard ")
	if !ok {
		return 0, false
	}
	digits, _, _ := strings.Cut(rest, "/")
	shard, err := strconv.Atoi(digits)
	return shard, err == nil
}

// TestIntegrationQueriesRunOnTheirShard traces queries and checks that the
// node coordinated each of them on the shard that owns its partition.
func TestIntegrationQueriesRunOnTheirShard(t *testing.T) {
	if *flagNAT {
		t.Skip("connections land on random shards through NAT")
	}
	createSchema(t)
	session := newIntegrationSession(t, true)
	// Until every shard has a connection, queries fall back to another
	// shard's connection.
	waitForEveryShard(t, session)

	s := sharding{shards: *flagShards, ignoreMSB: 12}
	matched, traced := 0, 0
	for k := 0; k < 100; k++ {
		var token int64
		require.NoError(t, session.Query(`SELECT token(k) FROM `+integrationKeyspace+`.kv WHERE k = ?`, k).Scan(&token))

		tracer := &traceIDs{}
		q := session.Query(`INSERT INTO `+integrationKeyspace+`.kv (k, v) VALUES (?, ?)`, k, k).Trace(tracer)
		require.NoError(t, q.Exec())
		require.Len(t, tracer.ids, 1)

		var shard int
		var ok bool
		assert.Eventually(t, func() bool {
			shard, ok = coordinatorShard(t, session, tracer.ids[0])
			return ok
		}, 10*time.Second, 50*time.Millisecond)
		if !ok {
			continue
		}
		traced++
		if shard == s.shardOf(token) {
			matched++
		}
	}
	assert.Equal(t, traced, matched, "queries coordinated on the shard that owns their token")
}

// TestIntegrationTargetingWithNAT checks that connections through NAT, which
// lands targeted connections on other shards, still serve queries.
func TestIntegrationTargetingWithNAT(t *testing.T) {
	if !*flagNAT {
		t.Skip("requires -scylla.nat")
	}
	createSchema(t)
	session := newIntegrationSession(t, true)
	for k := 0; k < 100; k++ {
		require.NoError(t, session.Query(`INSERT INTO `+integrationKeyspace+`.kv (k, v) VALUES (?, ?)`, k, k).Exec())
	}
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
	createSchema(t)

	measure := func(shardAware bool) float64 {
		session := newIntegrationSession(t, shardAware)
		if shardAware {
			waitForEveryShard(t, session)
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
