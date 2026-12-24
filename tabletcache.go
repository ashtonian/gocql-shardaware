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
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

const (
	// defaultMaxTablets is the default of WithMaxTablets.
	defaultMaxTablets = 262144
	// maxChunk is the most tablets a chunk holds.
	maxChunk = 128
)

type tableName struct {
	keyspace string
	table    string
}

// tabletCache holds the tablets a session learned from its nodes.
//
// Reads take no lock: a write replaces what it changes with a copy. The tablets
// of a table are divided into chunks, so learning one of n tablets copies one
// chunk and the list of the chunks, O(maxChunk + n/maxChunk), and finding the
// tablet of a token takes O(log n).
type tabletCache struct {
	maxTablets int

	tables atomic.Pointer[map[tableName]*tableTablets]

	// mu is held by writers. It guards size, the number of tablets of all
	// tables.
	mu   sync.Mutex
	size int
}

// tableTablets holds the known tablets of a table, which do not overlap, in
// token order. Tokens between them belong to tablets not learned yet.
type tableTablets struct {
	chunks atomic.Pointer[[][]tablet]
	// used is whether a request looked up a tablet since makeRoom was last
	// called.
	used atomic.Bool
}

func newTabletCache(maxTablets int) *tabletCache {
	c := &tabletCache{maxTablets: maxTablets}
	c.tables.Store(&map[tableName]*tableTablets{})
	return c
}

// find returns the tablet that token belongs to, if the cache knows it.
func (c *tabletCache) find(name tableName, token int64) (tablet, bool) {
	tables := *c.tables.Load()
	table, ok := tables[name]
	if !ok {
		return tablet{}, false
	}
	// Storing only the first use keeps the cache line shared between cores.
	if !table.used.Load() {
		table.used.Store(true)
	}
	t, ok := findTablet(*table.chunks.Load(), token)
	return t, ok
}

func findTablet(chunks [][]tablet, token int64) (tablet, bool) {
	i := sort.Search(len(chunks), func(i int) bool {
		chunk := chunks[i]
		return token <= chunk[len(chunk)-1].last
	})
	if i == len(chunks) {
		return tablet{}, false
	}
	chunk := chunks[i]
	j := sort.Search(len(chunk), func(j int) bool { return token <= chunk[j].last })
	t := chunk[j]
	if token <= t.first {
		return tablet{}, false
	}
	return t, true
}

// add adds t to a table, in place of the tablets it overlaps: the table was
// split or merged into other tablets, or the tablet has moved.
func (c *tabletCache) add(name tableName, t tablet) {
	// Requests that were sent to a tablet before it was learned all return it.
	known, ok := c.find(name, t.last)
	if ok && known.equal(t) {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	tables := *c.tables.Load()
	table, ok := tables[name]
	if ok {
		chunks, added := insertTablet(*table.chunks.Load(), t)
		table.chunks.Store(&chunks)
		c.size += added
	} else {
		table = &tableTablets{}
		table.used.Store(true)
		table.chunks.Store(&[][]tablet{{t}})
		c.setTable(name, table)
		c.size++
	}
	if c.size > c.maxTablets {
		c.makeRoom()
	}
}

// insertTablet returns a copy of chunks with t in place of the tablets it
// overlaps, and the difference in the number of tablets.
func insertTablet(chunks [][]tablet, t tablet) ([][]tablet, int) {
	// chunks[from:to] are the chunks t overlaps or belongs into.
	from := sort.Search(len(chunks), func(i int) bool {
		chunk := chunks[i]
		return chunk[len(chunk)-1].last > t.first
	})
	if from == len(chunks) {
		from--
	}
	to := from + 1
	for to < len(chunks) && chunks[to][0].first < t.last {
		to++
	}

	before := 0
	for _, chunk := range chunks[from:to] {
		before += len(chunk)
	}
	replaced := make([]tablet, 0, before+1)
	for _, chunk := range chunks[from:to] {
		for _, old := range chunk {
			if old.last <= t.first {
				replaced = append(replaced, old)
			}
		}
	}
	replaced = append(replaced, t)
	for _, chunk := range chunks[from:to] {
		for _, old := range chunk {
			if old.first >= t.last {
				replaced = append(replaced, old)
			}
		}
	}

	inserted := make([][]tablet, 0, len(chunks)+1)
	inserted = append(inserted, chunks[:from]...)
	inserted = appendChunks(inserted, replaced)
	inserted = append(inserted, chunks[to:]...)
	return inserted, len(replaced) - before
}

// appendChunks appends tablets to chunks, in equal parts if they are more than a
// chunk holds.
func appendChunks(chunks [][]tablet, tablets []tablet) [][]tablet {
	if len(tablets) <= maxChunk {
		chunks = append(chunks, tablets)
		return chunks
	}
	parts := (len(tablets) + maxChunk - 1) / maxChunk
	size := (len(tablets) + parts - 1) / parts
	for part := range slices.Chunk(tablets, size) {
		// A copy, so that the parts are freed separately.
		chunk := slices.Clone(part)
		chunks = append(chunks, chunk)
	}
	return chunks
}

// makeRoom removes the tables that no request used since it was last called, or
// every table if all were used. Their tablets are learned again as requests need
// them. It must be called with mu held.
func (c *tabletCache) makeRoom() {
	tables := *c.tables.Load()
	kept := map[tableName]*tableTablets{}
	size := 0
	for name, table := range tables {
		used := table.used.Swap(false)
		if used {
			kept[name] = table
			size += table.len()
		}
	}
	if len(kept) == len(tables) {
		kept = map[tableName]*tableTablets{}
		size = 0
	}
	c.tables.Store(&kept)
	c.size = size
}

// len returns the number of tablets of the table.
func (t *tableTablets) len() int {
	n := 0
	for _, chunk := range *t.chunks.Load() {
		n += len(chunk)
	}
	return n
}

// setTable adds a table. It must be called with mu held.
func (c *tabletCache) setTable(name tableName, table *tableTablets) {
	tables := *c.tables.Load()
	changed := make(map[tableName]*tableTablets, len(tables)+1)
	for otherName, other := range tables {
		changed[otherName] = other
	}
	changed[name] = table
	c.tables.Store(&changed)
}

// removeTables removes the tables that remove returns true for.
func (c *tabletCache) removeTables(remove func(name tableName) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	kept := map[tableName]*tableTablets{}
	size := 0
	for name, table := range *c.tables.Load() {
		if remove(name) {
			continue
		}
		kept[name] = table
		size += table.len()
	}
	c.tables.Store(&kept)
	c.size = size
}

// removeHost removes the tablets that have a replica on host. The nodes would
// not send them again while requests reach one of their other replicas.
func (c *tabletCache) removeHost(host gocql.UUID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	kept := map[tableName]*tableTablets{}
	size := 0
	for name, table := range *c.tables.Load() {
		var tablets []tablet
		for _, chunk := range *table.chunks.Load() {
			for _, t := range chunk {
				if !slices.Contains(t.hosts, host) {
					tablets = append(tablets, t)
				}
			}
		}
		if len(tablets) == 0 {
			continue
		}
		chunks := appendChunks(nil, tablets)
		table.chunks.Store(&chunks)
		kept[name] = table
		size += len(tablets)
	}
	c.tables.Store(&kept)
	c.size = size
}

// len returns the number of tablets in the cache.
func (c *tabletCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}
