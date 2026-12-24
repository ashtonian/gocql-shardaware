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
	"errors"
	"fmt"
	"slices"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// tabletsPayload is the key of a tablet in the custom payload of a response, in
// a session that opted in with keyTabletsRouting.
const tabletsPayload = "tablets-routing-v1"

// tablet is a part of a table: the partitions with a token after first, up to
// and including last. The replica hosts[i] serves it on its shard shards[i].
// Tablets are shared between goroutines and never modified.
type tablet struct {
	first  int64
	last   int64
	hosts  []gocql.UUID
	shards []int32
}

func (t tablet) equal(other tablet) bool {
	return t.first == other.first && t.last == other.last &&
		slices.Equal(t.hosts, other.hosts) && slices.Equal(t.shards, other.shards)
}

// errMalformedTablet is wrapped by every error of parseTablet.
var errMalformedTablet = errors.New("shardaware: malformed tablet")

// parseTablet parses the tablet a node sends when a request reached the wrong
// node or shard: a tuple<bigint, bigint, list<tuple<uuid, int>>> of the first
// token, the last token, and the host ID and shard of every replica.
func parseTablet(data []byte) (tablet, error) {
	const replicaSize = 4 + 16 + 4 + 4

	first, data, err := nextField(data, 8)
	if err != nil {
		err = fmt.Errorf("%w: first token: %w", errMalformedTablet, err)
		return tablet{}, err
	}
	last, data, err := nextField(data, 8)
	if err != nil {
		err = fmt.Errorf("%w: last token: %w", errMalformedTablet, err)
		return tablet{}, err
	}
	t := tablet{
		first: int64(binary.BigEndian.Uint64(first)),
		last:  int64(binary.BigEndian.Uint64(last)),
	}
	if t.first >= t.last {
		err = fmt.Errorf("%w: tokens %d to %d", errMalformedTablet, t.first, t.last)
		return tablet{}, err
	}

	if len(data) < 8 {
		err = fmt.Errorf("%w: %d bytes for the replicas", errMalformedTablet, len(data))
		return tablet{}, err
	}
	// The size of the list repeats what the number of replicas implies.
	count := int32(binary.BigEndian.Uint32(data[4:]))
	data = data[8:]
	if count < 1 || int(count) > len(data)/(4+replicaSize) {
		err = fmt.Errorf("%w: %d replicas in %d bytes", errMalformedTablet, count, len(data))
		return tablet{}, err
	}
	t.hosts = make([]gocql.UUID, count)
	t.shards = make([]int32, count)
	for i := range t.hosts {
		var replica []byte
		replica, data, err = nextField(data, replicaSize)
		if err != nil {
			err = fmt.Errorf("%w: replica %d: %w", errMalformedTablet, i, err)
			return tablet{}, err
		}
		host, replica, hostErr := nextField(replica, 16)
		if hostErr != nil {
			err = fmt.Errorf("%w: host of replica %d: %w", errMalformedTablet, i, hostErr)
			return tablet{}, err
		}
		shard, _, shardErr := nextField(replica, 4)
		if shardErr != nil {
			err = fmt.Errorf("%w: shard of replica %d: %w", errMalformedTablet, i, shardErr)
			return tablet{}, err
		}
		copy(t.hosts[i][:], host)
		t.shards[i] = int32(binary.BigEndian.Uint32(shard))
	}
	return t, nil
}

// nextField returns the value at the start of data, which must have size bytes
// after its length, and what follows it.
func nextField(data []byte, size int) (field, rest []byte, err error) {
	if len(data) < 4 {
		err = fmt.Errorf("%d bytes left for a length", len(data))
		return nil, nil, err
	}
	length := int32(binary.BigEndian.Uint32(data))
	data = data[4:]
	if int(length) != size || len(data) < size {
		err = fmt.Errorf("length %d with %d bytes left, want %d", length, len(data), size)
		return nil, nil, err
	}
	return data[:size], data[size:], nil
}
