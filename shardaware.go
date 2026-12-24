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

// Package shardaware routes queries to the ScyllaDB shard that owns their
// data, for github.com/apache/cassandra-gocql-driver/v2.
//
// A ScyllaDB node runs one shard per CPU core, and every connection is served
// by one shard. A query that arrives on the connection of the shard owning its
// partition is served without a cross-shard hop. Policy keeps one connection
// per shard of every node and sends each query routed by token to the
// connection of its shard. Dialer connects to the node's shard-aware port so
// that every connection lands on the shard the driver asks for.
//
// The partitions of a table that uses tablets are assigned to nodes and shards
// one tablet at a time instead of by token. A node sends the tablet of a query
// that reached the wrong node or shard along with the response, and Configure
// makes the session route later queries to the nodes and shards of the tablets
// it learned this way.
//
// See the README for the configuration, limitations and operations guide.
package shardaware

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strconv"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// Keys of the SUPPORTED options a ScyllaDB node sends, from
// https://github.com/scylladb/scylladb/blob/master/docs/dev/protocol-extensions.md
const (
	keyShard             = "SCYLLA_SHARD"
	keyShards            = "SCYLLA_NR_SHARDS"
	keyPartitioner       = "SCYLLA_PARTITIONER"
	keyShardingAlgorithm = "SCYLLA_SHARDING_ALGORITHM"
	keyShardingIgnoreMSB = "SCYLLA_SHARDING_IGNORE_MSB"
	keyShardAwarePort    = "SCYLLA_SHARD_AWARE_PORT"
	keyShardAwarePortTLS = "SCYLLA_SHARD_AWARE_PORT_SSL"

	murmur3Partitioner    = "org.apache.cassandra.dht.Murmur3Partitioner"
	biasedTokenRoundRobin = "biased-token-round-robin"
)

// Policy returns a gocql.ConnSelectionPolicy that gives every ScyllaDB node one
// slot per shard, and prefers the shard that owns a query's token. Nodes that
// do not report a sharding scheme Policy supports, such as Cassandra nodes,
// get a single slot, until a new connection reports one.
//
// Queries are routed by the token gocql.TokenAwareHostPolicy chose the node
// for, so Policy has no effect on queries to hosts chosen by other policies.
//
// Policy alone does not know the tablets of a table, and sends the queries to
// tables that use them to arbitrary shards. Use ConfigureRouting to route both.
func Policy() gocql.ConnSelectionPolicy {
	return policy{}
}

// policy is the gocql.ConnSelectionPolicy of Policy, and of ConfigureRouting
// with the tablets of the session.
type policy struct {
	tablets *tabletCache
}

func (p policy) HostLayout(host *gocql.HostInfo, supported map[string][]string) gocql.HostLayout {
	s, err := parseSharding(supported)
	if err != nil {
		return unshardedLayout{}
	}
	l := layout{sharding: s}
	if p.tablets == nil {
		return l
	}
	hostID, err := gocql.ParseUUID(host.HostID())
	if err != nil {
		// Tablets name their nodes by ID.
		return l
	}
	withTablets := tabletLayout{layout: l, hostID: hostID, tablets: p.tablets}
	return withTablets
}

// unshardedLayout is the gocql.HostLayout of a node that does not report a
// supported sharding scheme. A connection that reports one, for example after
// the node was upgraded, does not fit, so the pool builds a sharded layout.
type unshardedLayout struct{}

func (unshardedLayout) Slots() int {
	return 1
}

func (unshardedLayout) SlotOf(supported map[string][]string) (int, bool) {
	_, err := parseSharding(supported)
	return 0, err != nil
}

func (unshardedLayout) PreferredSlot(gocql.ConnRequest) (int, bool) {
	return 0, false
}

// sharding is a node's mapping of tokens to shards.
type sharding struct {
	shards    int
	ignoreMSB uint
}

var errNotSharded = errors.New("shardaware: node does not report a supported sharding scheme")

func parseSharding(supported map[string][]string) (sharding, error) {
	if option(supported, keyPartitioner) != murmur3Partitioner ||
		option(supported, keyShardingAlgorithm) != biasedTokenRoundRobin {
		return sharding{}, errNotSharded
	}
	shards, err := strconv.Atoi(option(supported, keyShards))
	if err != nil || shards < 1 || shards > gocql.MaxHostLayoutSlots {
		return sharding{}, fmt.Errorf("%w: %s=%q", errNotSharded, keyShards, option(supported, keyShards))
	}
	ignoreMSB, err := strconv.ParseUint(option(supported, keyShardingIgnoreMSB), 10, 6)
	if err != nil {
		return sharding{}, fmt.Errorf("%w: %s=%q", errNotSharded, keyShardingIgnoreMSB, option(supported, keyShardingIgnoreMSB))
	}
	return sharding{shards: shards, ignoreMSB: uint(ignoreMSB)}, nil
}

// shardOf returns the shard that owns token, as specified for the
// biased-token-round-robin algorithm: the token is biased to [0, 2^64), its
// ignoreMSB most significant bits are dropped, and the result is scaled to
// [0, shards).
func (s sharding) shardOf(token int64) int {
	biased := uint64(token) ^ (1 << 63)
	shard, _ := bits.Mul64(biased<<s.ignoreMSB, uint64(s.shards))
	return int(shard)
}

// layout is the gocql.HostLayout of a sharded node.
type layout struct {
	sharding sharding
}

func (l layout) Slots() int {
	return l.sharding.shards
}

func (l layout) SlotOf(supported map[string][]string) (int, bool) {
	s, err := parseSharding(supported)
	if err != nil || s != l.sharding {
		// The node restarted with a different number of shards.
		return 0, false
	}
	shard, err := strconv.Atoi(option(supported, keyShard))
	if err != nil {
		return 0, false
	}
	return shard, true
}

func (l layout) PreferredSlot(req gocql.ConnRequest) (int, bool) {
	token, ok := req.Murmur3Token()
	if !ok {
		return 0, false
	}
	return l.sharding.shardOf(token), true
}

// tabletLayout is the gocql.HostLayout of a sharded node in a session that
// learns tablets.
type tabletLayout struct {
	layout
	hostID  gocql.UUID
	tablets *tabletCache
}

func (l tabletLayout) PreferredSlot(req gocql.ConnRequest) (int, bool) {
	token, ok := req.Murmur3Token()
	if !ok {
		return 0, false
	}
	stmt := req.Statement()
	name := tableName{keyspace: stmt.Keyspace(), table: stmt.Table()}
	shard, ok := l.shardOf(name, token)
	return shard, ok
}

// shardOf returns the shard that serves the tablet of a token. The sharding
// algorithm of the node decides if the tablet is not known. For a table that
// does not use tablets it is right, and otherwise the node sends the tablet with
// its response unless the shard was the right one by chance.
func (l tabletLayout) shardOf(name tableName, token int64) (int, bool) {
	t, ok := l.tablets.find(name, token)
	if !ok {
		return l.sharding.shardOf(token), true
	}
	i := slices.Index(t.hosts, l.hostID)
	if i < 0 {
		// The node has to forward the request, whichever shard receives it.
		return 0, false
	}
	shard := int(t.shards[i])
	if shard < 0 || shard >= l.sharding.shards {
		// The tablet was learned before the node restarted with fewer shards.
		return 0, false
	}
	return shard, true
}

func option(supported map[string][]string, key string) string {
	if values := supported[key]; len(values) > 0 {
		return values[0]
	}
	return ""
}
