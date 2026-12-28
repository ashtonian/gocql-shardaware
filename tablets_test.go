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
	"encoding/binary"
	"math"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testHostID(i int) gocql.UUID {
	id := gocql.UUID{15: byte(i)}
	return id
}

// newTablet returns the tablet of the tokens after first up to last, with its
// replicas on the given hosts, on the shard of the same number.
func newTablet(first, last int64, hosts ...int) tablet {
	t := tablet{first: first, last: last}
	for _, host := range hosts {
		t.hosts = append(t.hosts, testHostID(host))
		t.shards = append(t.shards, int32(host))
	}
	return t
}

func appendField(data, field []byte) []byte {
	data = binary.BigEndian.AppendUint32(data, uint32(len(field)))
	data = append(data, field...)
	return data
}

// encodeTablet encodes t as a node does.
func encodeTablet(t tablet) []byte {
	replicas := binary.BigEndian.AppendUint32(nil, uint32(len(t.hosts)))
	for i, host := range t.hosts {
		replica := appendField(nil, host[:])
		shard := binary.BigEndian.AppendUint32(nil, uint32(t.shards[i]))
		replica = appendField(replica, shard)
		replicas = appendField(replicas, replica)
	}
	first := binary.BigEndian.AppendUint64(nil, uint64(t.first))
	last := binary.BigEndian.AppendUint64(nil, uint64(t.last))
	data := appendField(nil, first)
	data = appendField(data, last)
	data = appendField(data, replicas)
	return data
}

func TestParseTablet(t *testing.T) {
	want := newTablet(math.MinInt64, -5, 1, 2, 3)
	got, err := parseTablet(encodeTablet(want))
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestParseMalformedTablet(t *testing.T) {
	valid := encodeTablet(newTablet(-10, 10, 1, 2))
	// Every prefix ends within a field.
	for size := range valid {
		_, err := parseTablet(valid[:size])
		require.ErrorIs(t, err, errMalformedTablet, "first %d bytes", size)
	}

	// patched returns valid with the 4 bytes at offset replaced.
	patched := func(offset int, value int32) []byte {
		data := slices.Clone(valid)
		binary.BigEndian.PutUint32(data[offset:], uint32(value))
		return data
	}
	const countOffset = 12 + 12 + 4
	for _, tt := range []struct {
		name string
		data []byte
	}{
		{name: "null first token", data: patched(0, -1)},
		{name: "last token of the wrong size", data: patched(12, 4)},
		{name: "no replicas", data: patched(countOffset, 0)},
		{name: "negative number of replicas", data: patched(countOffset, -1)},
		{name: "more replicas than data", data: patched(countOffset, math.MaxInt32)},
		{name: "null replica", data: patched(countOffset+4, -1)},
		{name: "null host", data: patched(countOffset+8, -1)},
		{name: "null shard", data: patched(countOffset+8+4+16, -1)},
		{name: "empty token range", data: encodeTablet(newTablet(10, 10, 1))},
		{name: "reversed token range", data: encodeTablet(newTablet(10, -10, 1))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseTablet(tt.data)
			require.ErrorIs(t, err, errMalformedTablet)
		})
	}
}

var testTable = tableName{keyspace: "ks", table: "tbl"}

// knownTablets returns the tablets of a table, and checks that they are in token
// order without overlaps, in chunks that are not empty and not too large.
func knownTablets(t *testing.T, c *tabletCache, name tableName) []tablet {
	t.Helper()
	table, ok := (*c.tables.Load())[name]
	if !ok {
		return nil
	}
	var all []tablet
	for _, chunk := range *table.chunks.Load() {
		require.NotEmpty(t, chunk)
		require.LessOrEqual(t, len(chunk), maxChunk)
		all = append(all, chunk...)
	}
	for i := 1; i < len(all); i++ {
		require.LessOrEqual(t, all[i-1].last, all[i].first, "tablets %d and %d", i-1, i)
	}
	return all
}

func TestTabletCacheFind(t *testing.T) {
	c := newTabletCache(defaultMaxTablets)
	first := newTablet(math.MinInt64, -100, 1)
	middle := newTablet(0, 100, 2)
	last := newTablet(100, math.MaxInt64, 3)
	for _, added := range []tablet{last, first, middle} {
		c.add(testTable, added)
	}

	for _, tt := range []struct {
		token int64
		want  tablet
		known bool
	}{
		{token: math.MinInt64 + 1, want: first, known: true},
		{token: -100, want: first, known: true},
		{token: -99},
		{token: 0},
		{token: 1, want: middle, known: true},
		{token: 100, want: middle, known: true},
		{token: 101, want: last, known: true},
		{token: math.MaxInt64, want: last, known: true},
	} {
		got, ok := c.find(testTable, tt.token)
		assert.Equal(t, tt.known, ok, "token %d", tt.token)
		assert.Equal(t, tt.want, got, "token %d", tt.token)
	}
	_, ok := c.find(tableName{keyspace: "ks", table: "other"}, 1)
	assert.False(t, ok)
}

func TestTabletCacheReplacesOverlaps(t *testing.T) {
	quarters := []tablet{newTablet(0, 10, 1), newTablet(10, 20, 2), newTablet(20, 30, 3), newTablet(30, 40, 4)}
	for _, tt := range []struct {
		name  string
		added tablet
		want  []tablet
	}{
		{name: "moved", added: newTablet(10, 20, 5),
			want: []tablet{quarters[0], newTablet(10, 20, 5), quarters[2], quarters[3]}},
		{name: "split", added: newTablet(10, 15, 5),
			want: []tablet{quarters[0], newTablet(10, 15, 5), quarters[2], quarters[3]}},
		{name: "merged", added: newTablet(0, 20, 5),
			want: []tablet{newTablet(0, 20, 5), quarters[2], quarters[3]}},
		{name: "merged all", added: newTablet(-10, 50, 5),
			want: []tablet{newTablet(-10, 50, 5)}},
		{name: "partial overlaps", added: newTablet(5, 25, 5),
			want: []tablet{newTablet(5, 25, 5), quarters[3]}},
		{name: "before all", added: newTablet(-10, 0, 5),
			want: append([]tablet{newTablet(-10, 0, 5)}, quarters...)},
		{name: "after all", added: newTablet(50, 60, 5),
			want: append(slices.Clone(quarters), newTablet(50, 60, 5))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newTabletCache(defaultMaxTablets)
			for _, quarter := range quarters {
				c.add(testTable, quarter)
			}
			c.add(testTable, tt.added)
			assert.Equal(t, tt.want, knownTablets(t, c, testTable))
			assert.Equal(t, len(tt.want), c.len())
		})
	}
}

// TestTabletCacheMatchesList adds tablets of random ranges, and compares the
// cache with a list that is searched from start to end.
func TestTabletCacheMatchesList(t *testing.T) {
	const tokens = 4000
	random := rand.New(rand.NewSource(1))
	c := newTabletCache(defaultMaxTablets)
	var list []tablet
	most := 0
	for i := 0; i < 20000; i++ {
		first := random.Int63n(tokens)
		size := 1 + random.Int63n(3)
		if i%5000 == 4999 {
			// a merge across several chunks
			size = tokens / 2
		}
		added := newTablet(first, first+size, i%200)
		c.add(testTable, added)
		list = slices.DeleteFunc(list, func(old tablet) bool {
			overlaps := old.first < added.last && old.last > added.first
			return overlaps
		})
		list = append(list, added)
		most = max(most, len(list))

		token := random.Int63n(tokens + 3)
		j := slices.IndexFunc(list, func(old tablet) bool { return old.first < token && token <= old.last })
		got, ok := c.find(testTable, token)
		require.Equal(t, j >= 0, ok, "token %d after %d tablets", token, i)
		if ok {
			require.Equal(t, list[j], got)
		}
	}
	require.Greater(t, most, 4*maxChunk, "the tablets take several chunks")
	slices.SortFunc(list, func(a, b tablet) int { return int(a.first - b.first) })
	assert.Equal(t, list, knownTablets(t, c, testTable))
	assert.Equal(t, len(list), c.len())
}

func TestTabletCacheIsBounded(t *testing.T) {
	const maxTablets = 100
	c := newTabletCache(maxTablets)
	fill := func(name tableName, tablets int) {
		for i := int64(0); i < int64(tablets); i++ {
			c.add(name, newTablet(i, i+1, 1))
		}
	}
	idle := tableName{keyspace: "ks", table: "idle"}
	busy := tableName{keyspace: "ks", table: "busy"}
	fill(idle, 60)
	fill(busy, 40)
	require.Equal(t, maxTablets, c.len())

	// A tablet in place of a known one needs no room.
	moved := newTablet(0, 1, 2)
	c.add(busy, moved)
	assert.Equal(t, maxTablets, c.len())
	assert.Equal(t, moved, knownTablets(t, c, busy)[0])

	// Every table was used since the start, so all are forgotten.
	c.add(busy, newTablet(1000, 1001, 1))
	assert.Empty(t, *c.tables.Load())
	assert.Zero(t, c.len())

	// Only the table that no request used since then is forgotten next.
	fill(idle, 60)
	fill(busy, 40)
	for _, table := range *c.tables.Load() {
		table.used.Store(false)
	}
	_, ok := c.find(busy, 1)
	require.True(t, ok)
	c.add(busy, newTablet(2000, 2001, 1))
	assert.Len(t, knownTablets(t, c, busy), 41)
	assert.Empty(t, knownTablets(t, c, idle))
	assert.Equal(t, 41, c.len())
}

func TestTabletCacheRemove(t *testing.T) {
	c := newTabletCache(defaultMaxTablets)
	other := tableName{keyspace: "ks", table: "other"}
	elsewhere := tableName{keyspace: "ks2", table: "tbl"}
	c.add(testTable, newTablet(0, 10, 1, 2))
	c.add(testTable, newTablet(10, 20, 2, 3))
	c.add(other, newTablet(0, 10, 1))
	c.add(elsewhere, newTablet(0, 10, 3))

	c.removeHost(testHostID(1))
	assert.Equal(t, []tablet{newTablet(10, 20, 2, 3)}, knownTablets(t, c, testTable))
	assert.Empty(t, knownTablets(t, c, other))
	assert.Equal(t, 2, c.len())

	c.removeTables(func(name tableName) bool { return name.keyspace == "ks" })
	assert.Empty(t, knownTablets(t, c, testTable))
	assert.Equal(t, []tablet{newTablet(0, 10, 3)}, knownTablets(t, c, elsewhere))
	assert.Equal(t, 1, c.len())
}

// TestTabletCacheConcurrentUse is for the race detector. It also checks that a
// reader never misses a tablet that is only ever replaced.
func TestTabletCacheConcurrentUse(t *testing.T) {
	const tablets = 1000
	c := newTabletCache(defaultMaxTablets)
	for i := int64(0); i < tablets; i++ {
		c.add(testTable, newTablet(i, i+1, 1))
	}
	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := int64(0); i < tablets; i++ {
				c.add(testTable, newTablet(i, i+1, worker))
				c.add(tableName{keyspace: "ks", table: strings.Repeat("x", int(i%20))}, newTablet(0, 1, 1))
			}
		}()
		go func() {
			defer wg.Done()
			for i := int64(0); i < 10*tablets; i++ {
				token := i%tablets + 1
				got, ok := c.find(testTable, token)
				if !ok || got.last != token {
					t.Errorf("token %d: found %v, %t", token, got, ok)
					return
				}
			}
		}()
	}
	wg.Wait()
	assert.Len(t, knownTablets(t, c, testTable), tablets)
	assert.Equal(t, tablets+20, c.len())
}

func TestTabletLayoutShardOf(t *testing.T) {
	const shards = 4
	tablets := newTabletCache(defaultMaxTablets)
	tablets.add(testTable, newTablet(0, 10, 1, 2, 7))
	vnodes := sharding{shards: shards, ignoreMSB: 12}
	// unknown is a token of no known tablet, on a shard no replica is on.
	unknown := int64(11)
	for vnodes.shardOf(unknown) != 3 {
		unknown += 1 << 40
	}

	for _, tt := range []struct {
		name  string
		host  int
		token int64
		want  int
		ok    bool
	}{
		{name: "replica", host: 2, token: 5, want: 2, ok: true},
		{name: "tablet not known", host: 2, token: unknown, want: 3, ok: true},
		{name: "not a replica", host: 3, token: 5},
		{name: "shard the node does not have", host: 7, token: 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			l := tabletLayout{layout: layout{sharding: vnodes}, hostID: testHostID(tt.host), tablets: tablets}
			shard, ok := l.shardOf(testTable, tt.token)
			assert.Equal(t, tt.ok, ok)
			assert.Equal(t, tt.want, shard)
		})
	}
}

func newTestRouter(logger gocql.StructuredLogger) *tabletRouter {
	cache := newTabletCache(defaultMaxTablets)
	router := &tabletRouter{cache: cache, logger: logger}
	return router
}

func responseWith(key string, data []byte) gocql.ResponsePayloadEvent {
	event := gocql.ResponsePayloadEvent{
		Host:     &gocql.HostInfo{},
		Keyspace: testTable.keyspace,
		Table:    testTable.table,
		Payload:  map[string][]byte{key: data},
	}
	return event
}

func TestTabletRouterLearnsFromResponses(t *testing.T) {
	router := newTestRouter(nil)
	learned := newTablet(0, 10, 1, 2)
	data := encodeTablet(learned)

	router.OnResponsePayload(responseWith("other", data))
	unknownTable := responseWith(tabletsPayload, data)
	unknownTable.Table = ""
	router.OnResponsePayload(unknownTable)
	assert.Zero(t, router.cache.len())

	router.OnResponsePayload(responseWith(tabletsPayload, data))
	known := router.LocateReplicas(gocql.ReplicaRequest{Keyspace: "ks", Table: "tbl", Token: 10})
	assert.Equal(t, gocql.Replicas{Hosts: learned.hosts}, known)
	assert.Zero(t, router.LocateReplicas(gocql.ReplicaRequest{Keyspace: "ks", Table: "tbl", Token: 11}))
	assert.Zero(t, router.LocateReplicas(gocql.ReplicaRequest{Keyspace: "ks", Table: "other", Token: 10}))
}

// warnings counts the warnings it is given.
type warnings struct {
	gocql.StructuredLogger
	count int
}

func (w *warnings) Warning(string, ...gocql.LogField) { w.count++ }

func TestTabletRouterIgnoresMalformedTablets(t *testing.T) {
	logger := &warnings{}
	router := newTestRouter(logger)
	for i := 0; i < 3; i++ {
		router.OnResponsePayload(responseWith(tabletsPayload, []byte("malformed")))
	}
	assert.Zero(t, router.cache.len())
	assert.Equal(t, 1, logger.count)
}

func TestTabletRouterForgetsOutdatedTablets(t *testing.T) {
	other := tableName{keyspace: "ks", table: "other"}
	elsewhere := tableName{keyspace: "ks2", table: "tbl"}
	for _, tt := range []struct {
		name  string
		event func(*tabletRouter)
		want  []tableName
	}{
		{
			name: "table dropped",
			event: func(r *tabletRouter) {
				table := &gocql.TableMetadata{Keyspace: "ks", Name: "tbl"}
				r.OnTableDropped(gocql.OnTableDroppedEvent{Table: table})
			},
			want: []tableName{other, elsewhere},
		},
		{
			name: "keyspace dropped",
			event: func(r *tabletRouter) {
				keyspace := &gocql.KeyspaceMetadata{Name: "ks"}
				r.OnKeyspaceDropped(gocql.OnKeyspaceDroppedEvent{Keyspace: keyspace})
			},
			want: []tableName{elsewhere},
		},
		{
			name: "replication changed",
			event: func(r *tabletRouter) {
				keyspace := &gocql.KeyspaceMetadata{Name: "ks"}
				r.OnKeyspaceUpdated(gocql.OnKeyspaceUpdatedEvent{Old: keyspace, New: keyspace})
			},
			want: []tableName{elsewhere},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			router := newTestRouter(nil)
			for _, name := range []tableName{testTable, other, elsewhere} {
				router.cache.add(name, newTablet(0, 10, 1))
			}
			tt.event(router)
			var left []tableName
			for name := range *router.cache.tables.Load() {
				left = append(left, name)
			}
			assert.ElementsMatch(t, tt.want, left)
		})
	}
}

// uniformTablets returns n tablets of equal size that cover all tokens, with
// three replicas each.
func uniformTablets(n int) []tablet {
	tablets := make([]tablet, n)
	size := math.MaxUint64 / uint64(n)
	first := int64(math.MinInt64)
	for i := range tablets {
		last := first + int64(size)
		if i == n-1 {
			last = math.MaxInt64
		}
		tablets[i] = newTablet(first, last, i%100, (i+1)%100, (i+2)%100)
		first = last
	}
	return tablets
}

func BenchmarkTabletCacheFind(b *testing.B) {
	for _, n := range []int{100, 10000, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			c := newTabletCache(defaultMaxTablets)
			for _, t := range uniformTablets(n) {
				c.add(testTable, t)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				random := rand.New(rand.NewSource(1))
				for pb.Next() {
					_, ok := c.find(testTable, int64(random.Uint64()))
					if !ok {
						b.Error("tablet not found")
						return
					}
				}
			})
		})
	}
}

// BenchmarkTabletCacheLearn learns every tablet of a table in random order, and
// reports the time per tablet.
func BenchmarkTabletCacheLearn(b *testing.B) {
	for _, n := range []int{100, 10000, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			tablets := uniformTablets(n)
			random := rand.New(rand.NewSource(1))
			random.Shuffle(n, func(i, j int) { tablets[i], tablets[j] = tablets[j], tablets[i] })
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c := newTabletCache(defaultMaxTablets)
				for _, t := range tablets {
					c.add(testTable, t)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/tablet")
		})
	}
}
