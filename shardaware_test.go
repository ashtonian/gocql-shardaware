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
	"math"
	"strconv"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
)

func scyllaOptions(shard, shards, ignoreMSB int) map[string][]string {
	return map[string][]string{
		keyShard:             {strconv.Itoa(shard)},
		keyShards:            {strconv.Itoa(shards)},
		keyPartitioner:       {murmur3Partitioner},
		keyShardingAlgorithm: {biasedTokenRoundRobin},
		keyShardingIgnoreMSB: {strconv.Itoa(ignoreMSB)},
		keyShardAwarePort:    {"19042"},
		keyShardAwarePortTLS: {"19142"},
	}
}

func TestShardOf(t *testing.T) {
	s := sharding{shards: 4, ignoreMSB: 12}
	for _, tt := range shardOfTests {
		if got := s.shardOf(tt.token); got != tt.shard {
			t.Fatalf("shardOf(%d) = %d, want %d", tt.token, got, tt.shard)
		}
	}
}

func TestShardOfBounds(t *testing.T) {
	tests := []struct {
		name  string
		s     sharding
		token int64
		want  int
	}{
		{name: "minimum token", s: sharding{shards: 7}, token: math.MinInt64, want: 0},
		{name: "maximum token", s: sharding{shards: 7}, token: math.MaxInt64, want: 6},
		{name: "single shard", s: sharding{shards: 1, ignoreMSB: 12}, token: 42, want: 0},
		{name: "dropped bits", s: sharding{shards: 2, ignoreMSB: 1}, token: 0, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.s.shardOf(tt.token))
		})
	}
}

func TestPolicyHostLayout(t *testing.T) {
	tests := []struct {
		name      string
		supported map[string][]string
		wantSlots int
	}{
		{name: "sharded node", supported: scyllaOptions(0, 8, 12), wantSlots: 8},
		{name: "ignore msb zero", supported: scyllaOptions(0, 8, 0), wantSlots: 8},
		{name: "cassandra node", supported: map[string][]string{"CQL_VERSION": {"3.4.7"}}, wantSlots: 1},
		{name: "other partitioner", supported: with(scyllaOptions(0, 8, 12), keyPartitioner, "org.apache.cassandra.dht.RandomPartitioner"), wantSlots: 1},
		{name: "other algorithm", supported: with(scyllaOptions(0, 8, 12), keyShardingAlgorithm, "other"), wantSlots: 1},
		{name: "no shards", supported: with(scyllaOptions(0, 8, 12), keyShards, "0"), wantSlots: 1},
		{name: "too many shards", supported: with(scyllaOptions(0, 8, 12), keyShards, strconv.Itoa(gocql.MaxHostLayoutSlots+1)), wantSlots: 1},
		{name: "invalid ignore msb", supported: with(scyllaOptions(0, 8, 12), keyShardingIgnoreMSB, "64"), wantSlots: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			layout := Policy().HostLayout(&gocql.HostInfo{}, tt.supported)
			assert.Equal(t, tt.wantSlots, layout.Slots())
		})
	}
}

func with(supported map[string][]string, key, value string) map[string][]string {
	supported[key] = []string{value}
	return supported
}

func TestLayoutSlotOf(t *testing.T) {
	l := Policy().HostLayout(&gocql.HostInfo{}, scyllaOptions(0, 8, 12))

	tests := []struct {
		name      string
		supported map[string][]string
		wantSlot  int
		wantOK    bool
	}{
		{name: "shard of the connection", supported: scyllaOptions(5, 8, 12), wantSlot: 5, wantOK: true},
		{name: "node restarted with other shards", supported: scyllaOptions(5, 4, 12)},
		{name: "node restarted with other ignore msb", supported: scyllaOptions(5, 8, 11)},
		{name: "missing shard", supported: with(scyllaOptions(5, 8, 12), keyShard, "")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			slot, ok := l.SlotOf(tt.supported)
			assert.Equal(t, tt.wantOK, ok)
			if tt.wantOK {
				assert.Equal(t, tt.wantSlot, slot)
			}
		})
	}
}

func TestUnshardedLayoutSlotOf(t *testing.T) {
	l := Policy().HostLayout(&gocql.HostInfo{}, map[string][]string{"CQL_VERSION": {"3.4.7"}})

	slot, ok := l.SlotOf(map[string][]string{"CQL_VERSION": {"3.4.7"}})
	assert.True(t, ok, "connections of an unsharded node fit its layout")
	assert.Zero(t, slot)
	_, ok = l.SlotOf(scyllaOptions(5, 8, 12))
	assert.False(t, ok, "a connection that reports shards, after an upgrade, does not fit")
	_, ok = l.PreferredSlot(gocql.ConnRequest{})
	assert.False(t, ok)
}

func TestLayoutPreferredSlotWithoutToken(t *testing.T) {
	l := Policy().HostLayout(&gocql.HostInfo{}, scyllaOptions(0, 8, 12))

	_, ok := l.PreferredSlot(gocql.ConnRequest{})
	assert.False(t, ok, "requests without a routing token have no preferred shard")
}
