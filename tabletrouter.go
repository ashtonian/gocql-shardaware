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
	"sync/atomic"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// keyTabletsRouting is the extension that makes a node send the tablet of a
// request that reached the wrong node or shard. A node that supports it lists it
// in its SUPPORTED options, and a client asks for it in its STARTUP options.
const keyTabletsRouting = "TABLETS_ROUTING_V1"

// tabletRouter learns the tablets of a session from the responses of its nodes,
// and tells the driver which nodes and shards serve them.
type tabletRouter struct {
	cache  *tabletCache
	logger gocql.StructuredLogger
	// malformed is whether a malformed tablet was logged. Every response of a
	// node could have one, so only the first is.
	malformed atomic.Bool
}

// startupOptions asks a node that supports it for tablets.
func (r *tabletRouter) startupOptions(_ *gocql.HostInfo, supported map[string][]string) map[string]string {
	_, ok := supported[keyTabletsRouting]
	if !ok {
		return nil
	}
	return map[string]string{keyTabletsRouting: ""}
}

// OnResponsePayload implements gocql.ResponsePayloadListener.
func (r *tabletRouter) OnResponsePayload(event gocql.ResponsePayloadEvent) {
	data, ok := event.Payload[tabletsPayload]
	if !ok || event.Table == "" {
		return
	}
	t, err := parseTablet(data)
	if err != nil {
		// The request itself succeeded, and is routed as before.
		logged := r.malformed.Swap(true)
		if !logged && r.logger != nil {
			r.logger.Warning("Ignoring malformed tablets of ScyllaDB nodes.",
				gocql.NewLogFieldString("host", event.Host.HostID()),
				gocql.NewLogFieldString("keyspace", event.Keyspace),
				gocql.NewLogFieldString("table", event.Table),
				gocql.NewLogFieldError("err", err))
		}
		return
	}
	name := tableName{keyspace: event.Keyspace, table: event.Table}
	r.cache.add(name, t)
}

// LocateReplicas implements gocql.ReplicaLocator.
func (r *tabletRouter) LocateReplicas(req gocql.ReplicaRequest) gocql.Replicas {
	name := tableName{keyspace: req.Keyspace, table: req.Table}
	t, ok := r.cache.find(name, req.Token)
	if !ok {
		return gocql.Replicas{}
	}
	return gocql.Replicas{Hosts: t.hosts}
}

// The driver learns a tablet again only when a request reaches a node or shard
// that does not serve it. The events below change the replicas of a tablet in
// ways that leave the known ones valid, so its entry has to be removed.

func (r *tabletRouter) OnKeyspaceCreated(gocql.OnKeyspaceCreatedEvent) {}

// OnKeyspaceUpdated removes the tablets of a keyspace, whose replication may
// have changed.
func (r *tabletRouter) OnKeyspaceUpdated(event gocql.OnKeyspaceUpdatedEvent) {
	r.removeKeyspace(event.New.Name)
}

func (r *tabletRouter) OnKeyspaceDropped(event gocql.OnKeyspaceDroppedEvent) {
	r.removeKeyspace(event.Keyspace.Name)
}

func (r *tabletRouter) removeKeyspace(keyspace string) {
	r.cache.removeTables(func(name tableName) bool { return name.keyspace == keyspace })
}

func (r *tabletRouter) OnTableCreated(gocql.OnTableCreatedEvent) {}

func (r *tabletRouter) OnTableUpdated(gocql.OnTableUpdatedEvent) {}

func (r *tabletRouter) OnTableDropped(event gocql.OnTableDroppedEvent) {
	dropped := tableName{keyspace: event.Table.Keyspace, table: event.Table.Name}
	r.cache.removeTables(func(name tableName) bool { return name == dropped })
}

func (r *tabletRouter) OnNewHost(gocql.NewHostEvent) {}

func (r *tabletRouter) OnRemovedHost(event gocql.RemovedHostEvent) {
	host, err := gocql.ParseUUID(event.Host.HostID())
	if err != nil {
		// No tablet names a host without an ID.
		return
	}
	r.cache.removeHost(host)
}
