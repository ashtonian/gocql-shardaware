# gocql-shardaware

Shard-aware query routing for ScyllaDB with
[`github.com/apache/cassandra-gocql-driver/v2`](https://github.com/apache/cassandra-gocql-driver).

> **Status:** prototype. It depends on driver APIs (`ConnSelectionPolicy`,
> `HostLayout`, `TargetedHostDialer`) that are proposed upstream in
> [apache/cassandra-gocql-driver#1995](https://github.com/apache/cassandra-gocql-driver/pull/1995)
> and not yet released, and on three more for tablets (`ReplicaLocator`,
> `StartupOptions`, `ResponsePayloadListener`) that are only in a fork of the
> driver so far. Until a driver release ships them, this module and
> every module that imports it build against a fork of the driver (see
> [Installing](#installing)).

## Overview

A ScyllaDB node runs one *shard* per CPU core, and every client connection is
served by one shard. When a query arrives on a shard that does not own its
partition, the node forwards it to the owning shard. That cross-shard hop
costs CPU and latency on the node.

This module removes the hop:

- **`Policy()`** is a `gocql.ConnSelectionPolicy`. It gives every ScyllaDB node
  one connection slot per shard, from the sharding parameters the node
  reports when a connection is opened (`SCYLLA_NR_SHARDS`,
  `SCYLLA_SHARDING_IGNORE_MSB`, …). It sends each query routed by token to the
  connection of the shard that owns the token.
- **`Dialer`** is a `gocql.HostDialer` and `gocql.TargetedHostDialer`. When the
  driver needs a connection to shard *s* of *n*, it connects to the node's
  shard-aware port (default 19042, or 19142 for TLS) from a source port *p*
  with `p % n == s`, so the connection lands on shard *s*.
- **Tablets.** The partitions of a table that uses tablets are placed on nodes
  and shards one tablet at a time, not by the node's sharding algorithm. The
  session asks every node for the `TABLETS_ROUTING_V1` protocol extension. A node
  that receives a query for a tablet it does not serve, or on the wrong shard,
  then sends the tablet along with the response, and later queries go to the
  tablet's replicas and shards.
- **`Configure()`** sets all of this on a `gocql.ClusterConfig`, and
  **`ConfigureRouting()`** all but the `Dialer`.

The driver's connection pool keeps ownership of connection lifecycles. This
module only describes shards and how to reach them. Nodes that do not report a
supported sharding scheme, such as Cassandra nodes, get a single slot, the
driver's default behaviour, until a new connection reports one, for example
after an upgrade.

```go
cluster := gocql.NewCluster("10.0.0.1", "10.0.0.2", "10.0.0.3")
cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy(), gocql.ShuffleReplicas())
if err := shardaware.Configure(cluster); err != nil {
	return err
}
session, err := cluster.CreateSession()
```

### Installing

```sh
go get github.com/ashtonian/gocql-shardaware@main
```

The driver APIs this module uses are not in a driver release yet. They are in
the branch `cassgo-tablet-hooks` of
[`github.com/ashtonian/cassandra-gocql-driver`](https://github.com/ashtonian/cassandra-gocql-driver),
which is the branch of the pull request above plus the interfaces for tablets,
two fixes for batches, and a fix for the host policies on 32-bit platforms, where
they panic after 2^31 picks. Go ignores the `replace` directives of dependencies,
so add the one from this module's `go.mod` to the `go.mod` of your own module:

```
replace github.com/apache/cassandra-gocql-driver/v2 => github.com/ashtonian/cassandra-gocql-driver/v2 v2.0.0-20261228163030-1e7b5c5d2052
```

Without it the build fails with errors such as
`undefined: gocql.TargetedHostDialer`. The version is the fork's commit
`1e7b5c5d2052`, which its tag `tablet-hooks-2026-12-28` keeps available when the
branch is rebased. Every package of your program then builds against the fork, so
the fork's fixes apply to all of your sessions. Remove the directive once a
driver release has the interfaces and this module requires that release.

### Limitations

- **Tablets are learned from misrouted queries.** The first query to a tablet
  goes to an arbitrary node and shard, unless they are the right ones by chance,
  and so does the first one after a tablet moves. Nodes send no tablets with the
  responses to batches, so a session that only runs batches on a table never
  learns its tablets; batches do use the tablets that queries learned.
- **Tablets of queries with an explicit routing key** (`Query.RoutingKey`) are
  neither learned nor used, because the driver does not know their table.
- **A replica added to a tablet** stays unused until the session learns the
  tablet again, because a node sends nothing while queries reach any of the
  tablet's replicas. The session forgets the tablets of a keyspace when its
  replication changes, and those with a replica on a node that was removed.
- **Token-aware routing is required.** Queries are routed by the token
  `gocql.TokenAwareHostPolicy` chose the node for. With any other host
  selection policy, queries use the least busy connection.
- **Routing keys.** The driver can only compute a token when every partition
  key column is bound as a parameter (see the driver's documentation on
  token-aware routing).

## Configuration

`Configure(cluster, opts...)` reads these `gocql.ClusterConfig` fields:

| Field | Type | Default | Effect |
|---|---|---|---|
| `PoolConfig.HostSelectionPolicy` | `gocql.HostSelectionPolicy` | `RoundRobinHostPolicy()` | Must be a `TokenAwareHostPolicy` for queries to be routed to shards. Every replica it picks is routed to its shard, so `ShuffleReplicas()` (which the driver recommends) costs nothing here. |
| `NumConns` | `int` | `2` | Connections per node. Each shard gets `ceil(NumConns/shards)`, so the default gives one connection per shard. |
| `Dialer` | `gocql.Dialer` | `nil` | If set, must be a `*net.Dialer` (otherwise `ErrDialerNotNet`). Its timeout and keep-alive are used. |
| `ConnectTimeout` | `time.Duration` | `11s` | Dial timeout when `Dialer` is not set, and the limit of every TLS handshake. |
| `SocketKeepalive` | `time.Duration` | `15s` (Go default) | TCP keep-alive when `Dialer` is not set and the value is > 0. |
| `HostDialer` | `gocql.HostDialer` | `nil` | Must be unset (otherwise `ErrHostDialerSet`). `Configure` sets it to a `*shardaware.Dialer`. |
| `PoolConfig.ReplicaLocator` | `gocql.ReplicaLocator` | `nil` | Must be unset (otherwise `ErrReplicaLocatorSet`). Set to the session's tablets. |
| `StartupOptions` | `func(*gocql.HostInfo, map[string][]string) map[string]string` | `nil` | Kept. `TABLETS_ROUTING_V1` is added to the options it returns, for nodes that support it. |
| `ResponsePayloadListener` | `gocql.ResponsePayloadListener` | `nil` | Kept, and called before the session's tablets are updated. |
| `Metadata.CacheMode` | `gocql.MetadataCacheMode` | `gocql.Full` | Which schema changes make the session forget tablets: dropped tables and changed or dropped keyspaces with `Full`, keyspaces only with `KeyspaceOnly`, none with `Disabled`. Set it before `Configure`. |
| `Metadata.HostListener.TopologyChangeListener`, `Metadata.SchemaListener.KeyspaceChangeListener`, `.TableChangeListener` | listeners | `nil` | Kept. The session's tablets are updated first. Set them before `Configure`: a listener set later replaces the module's. |
| `SslOpts` | `*gocql.SslOptions` | `nil` | Ignored by the driver once a `HostDialer` is set. If set, pass the TLS configuration with `WithTLSConfig` (otherwise `ErrTLSConfigRequired`). |
| `Logger` | `gocql.StructuredLogger` | driver default | Receives the warnings of the dialer, and one about malformed tablets. |
| `AddressTranslator` | `gocql.AddressTranslator` | `nil` | Applied to the shard-aware ports too: the dialer asks the driver (`HostInfo.ConnectAddressForPort`) where to reach them, so a translator that maps each node to its own ports must map the shard-aware ports as well. |
| `ReconnectInterval` | `time.Duration` | `60s` | How often the driver reconnects nodes it marked down, such as a restarting node, and how long the pool waits before trying again to fill shards that new connections never landed on. |
| `ConvictionPolicy` | `gocql.ConvictionPolicy` | `&SimpleConvictionPolicy{}` | Decides how a restarted node is recovered (see Operations). By default the node is marked down and gets a new pool with its current shards. A policy that keeps the node up keeps its pool, which rebuilds its layout if the node's shard count changed. |

Dialer options (`NewDialer(opts...)`, or as extra `Configure` arguments):

| Option | Default | Effect |
|---|---|---|
| `WithNetDialer(*net.Dialer)` | zero `net.Dialer` | Timeout, keep-alive and local address for every dial. For shard-aware dials the port of its `LocalAddr` is overridden and its IP address is kept. |
| `WithTLSConfig(*tls.Config)` | none (plain TCP) | Establish TLS sessions, and use the node's TLS shard-aware port (`SCYLLA_SHARD_AWARE_PORT_SSL`). |
| `WithHandshakeTimeout(time.Duration)` | `11s`; `Configure` uses `ConnectTimeout` | Limit of every TLS handshake. `0` means no limit. |
| `WithLogger(gocql.StructuredLogger)` | discard | Where the dialer reports falling back to the regular port. |

Routing options (`ConfigureRouting(cluster, opts...)`, or as extra `Configure`
arguments):

| Option | Default | Effect |
|---|---|---|
| `WithMaxTablets(int)` | `262144` | Most tablets the session remembers, of all tables. The default takes about 35 MB with three replicas per tablet. At the limit the session forgets the tables it has not queried since it last reached the limit, or every table if it queried all, and learns their tablets again. Less than 1 is `ErrMaxTablets`. |

Fixed behaviour:

| Behaviour | Value | Where |
|---|---|---|
| Source port range for shard-aware dials | 32768–65535 | `dialer.go` |
| Cool-down after the shard-aware port is unreachable, or fails the TLS handshake, while the regular port works | 5 minutes, per shard-aware address | `dialer.go` |
| Source ports tried after `EADDRNOTAVAIL` before a dial gives up | 16 | `dialer.go` |
| Cool-down after a targeted connection lands on another shard (NAT) or fails its CQL handshake | 5 minutes, per node | driver pool |
| Spare connections kept while shards are missing | 2 × shards per node | driver pool |
| Cost of a tablet lookup and of learning one of *n* tablets of a table | O(log *n*) without a lock; copies at most 128 tablets and the list of *n*/128 chunks | `tabletcache.go` |
| Largest shard count used | 4096 (`gocql.MaxHostLayoutSlots`); a node reporting more gets a single slot | `shardaware.go` |

To route queries to shards without the shard-aware port, for example behind a
proxy or with a custom `Dialer`, use `ConfigureRouting` instead of `Configure`:

```go
if err := shardaware.ConfigureRouting(cluster); err != nil {
	return err
}
```

The pool then opens connections until every shard has one. A ScyllaDB node
assigns each new connection to its least connected shard.

## External dependencies

| Dependency | Version | Purpose |
|---|---|---|
| `github.com/apache/cassandra-gocql-driver/v2` | v2.2.0 plus the interfaces: `github.com/ashtonian/cassandra-gocql-driver/v2` at tag `tablet-hooks-2026-12-28`, through the `replace` directive in `go.mod` (see Installing) | Driver, `ConnSelectionPolicy`, `TargetedHostDialer`, `HostInfo.ConnectAddressForPort`, `ReplicaLocator`, `StartupOptions` and `ResponsePayloadListener` APIs |
| `github.com/stretchr/testify` | v1.12.1 | Tests |
| ScyllaDB | 2026.3.5 and 2026.4.2 tested | Server. Any version that reports the sharding SUPPORTED options and the shard-aware port. |
| Docker | — | Integration tests only. The network run uses the `docker:29.10.2-cli` image. |

## API

| Identifier | Description |
|---|---|
| `Configure(*gocql.ClusterConfig, ...Option) error` | Everything `ConfigureRouting` sets, and `HostDialer`. Takes routing and dialer options. On error, the config is left unchanged. |
| `ConfigureRouting(*gocql.ClusterConfig, ...RoutingOption) error` | Routes queries to nodes and shards, tables with tablets included. Sets `PoolConfig.ConnSelectionPolicy` and `PoolConfig.ReplicaLocator`, and adds to `StartupOptions`, `ResponsePayloadListener` and the listeners of `Metadata`. On error, the config is left unchanged. Sessions created from the same configuration share the tablets they learn. |
| `Policy() gocql.ConnSelectionPolicy` | One slot per shard; prefers the shard of the query's Murmur3 token. Does not know tablets. |
| `NewDialer(...DialerOption) *Dialer` | Shard-aware `gocql.TargetedHostDialer`. |
| `(*Dialer).DialHost` | Connects to the node's regular port. |
| `(*Dialer).DialHostTarget` | Connects to the requested shard through the shard-aware port, falling back to the regular port. |
| `Option`, `DialerOption`, `RoutingOption` | What `Configure` takes: either of the other two. |
| `ErrHostDialerSet`, `ErrDialerNotNet`, `ErrTLSConfigRequired` | `Configure` errors, for `errors.Is`. |
| `ErrReplicaLocatorSet`, `ErrMaxTablets` | `Configure` and `ConfigureRouting` errors, for `errors.Is`. |

## Build, run, test

```sh
make lint                       # go vet (unit and integration tags) + gofmt
make test-race                  # unit tests, including 10,000 token-to-shard vectors

make scylla-start               # one ScyllaDB node, --smp 4, on Docker network gocql-shardaware
make test-integration-network   # tests from a container on that network: targeting, routing, cross-shard ops, restarts, TLS, tablets
make test-integration-nat       # tests from this host through Docker port forwarding: NAT fallback, translated ports, routing, restarts, TLS
make scylla-stop

make scylla-cluster-start       # three ScyllaDB nodes, --smp 2, on the same network
make test-integration-cluster   # the routing, targeting and tablet tests against every node
make scylla-cluster-stop

go test -run '^$' -bench Tablet .   # cost of looking up and learning tablets
```

`scylla-stop` and `scylla-cluster-stop` remove each node's data with its
container. A node keeps about 0.5 GB in an anonymous Docker volume, and
ScyllaDB refuses to bootstrap once the Docker VM's disk is nearly full: a
cluster node then exits with `critical_disk_utilization_exception` in
`docker logs`. If that happens, check `docker system df` and remove the
unattached volumes that other runs left behind.

The `network` run is the meaningful one for shard targeting. On a Mac, Docker's
port forwarding (OrbStack's and Docker Desktop's alike) rewrites source ports,
so through a published port every targeted connection lands on a random shard.
The `nat` run checks that the driver detects this and keeps working.

| Test | Checks |
|---|---|
| `TestIntegrationQueriesRunOnTheirShard` | Once the session has a connection to every shard, every traced write is coordinated on the shard that owns its key. |
| `TestIntegrationTargetingWithNAT` | Through NAT, targeted connections reach the shard-aware port at the port NAT publishes it at, through the session's address translator, and queries succeed while the pool falls back from targeting. |
| `TestIntegrationCrossShardOps` | The node's cross-shard operations for client requests during 2000 writes, without and with shard awareness. With it they are fewer than a twentieth. |
| `TestIntegrationTargetsEveryShardOnce` | Ten sessions opened in parallel, competing for source ports, each target every shard but the first connection's exactly once. |
| `TestIntegrationRestart` | After ScyllaDB restarts, sessions reconnect to every shard, target each once and route every write to its shard. One session recovers with a new pool (the default), one by refilling its existing pool. |
| `TestIntegrationReshard` | After ScyllaDB restarts with `-scylla.reshard` shards, both kinds of session connect to and route by the new shards. The node is restored afterwards. |
| `TestIntegrationTLS` | The node is restarted with client encryption on `-scylla.tls-port` and the TLS shard-aware port 19142, with a certificate the test issues. A TLS session connects to every shard through the TLS shard-aware port, targets each once (through NAT: reaches it) and routes every write to its shard. The node's configuration is restored afterwards. |
| `TestIntegrationTabletRouting` | A session writes every key of a table with tablets twice. Every write of the second pass is coordinated by a replica of the key's tablet, on the shard that owns it, as `system.tablets` places them. |
| `TestIntegrationTabletChanges` | A session keeps writing to a table while tablets are moved to another shard and another node, the table is split into twice the tablets, its replication factor is raised, it is dropped and created again and, with `-scylla.decommission`, a node is removed. After each change the session's writes reach the right nodes and shards again. Needs three nodes and `-scylla.api-port`. |
| `TestIntegrationTabletCrossShardOps` | The node's cross-shard operations during 2000 writes to a table with tablets, before and after the session has learned them. Afterwards they are fewer than 20. |

The tablet tests drop their keyspace: ScyllaDB refuses to start with fewer shards
while a tablets keyspace exists ("reducing shard count with tablet-enabled tables
is not yet supported"), which would fail `TestIntegrationReshard` in a later run.

Every routing check traces writes and reads the coordinating shard from
`system_traces.events`. The node coordinates a write on the shard of the
connection it arrived on, so a write coordinated on its key's shard proves the
session holds a connection to that shard.

The restart tests restart ScyllaDB inside its container
(`docker exec <container> supervisorctl stop|start scylla`), so the node keeps
its address, data and host ID. To change the shard count they rewrite `--smp`
in `/etc/scylla.d/docker.conf`, which the image's entrypoint writes from the
container's command on every container start.

| Flag | Default | Meaning |
|---|---|---|
| `-scylla.hosts` | `127.0.0.1` | Comma-separated contact points, one for every node. The routing and targeting tests check every node; the others skip with more than one. |
| `-scylla.shards` | `4` | The node's `--smp`. |
| `-scylla.metrics` | empty | Prometheus URL for the tests of cross-shard operations, skipped when empty. |
| `-scylla.api-port` | `0` | Port of the nodes' REST API, for `TestIntegrationTabletChanges`, skipped when `0`. |
| `-scylla.decommission` | `false` | Lets `TestIntegrationTabletChanges` remove a node. The cluster has to be started again afterwards. |
| `-scylla.nat` | `false` | The driver reaches the node through NAT that rewrites source ports. |
| `-scylla.container` | empty | Docker container of the single node, for the restart tests, skipped when empty. |
| `-scylla.reshard` | `2` | Shards `TestIntegrationReshard` restarts the node with. Must differ from `-scylla.shards`. Fewer shards only work while the node has no tablets keyspace. |
| `-scylla.nat-ports` | `19042=29042,19142=29142` | With `-scylla.nat`, node ports NAT publishes at other ports, as `port=published` pairs. The session connects to the published CQL port, and the test cluster's address translator maps the others. A published port must not be the number of a node port that is published elsewhere. |
| `-scylla.tls-port` | `9142` | CQL port `TestIntegrationTLS` enables TLS on. |

| Make variable | Default | Meaning |
|---|---|---|
| `SCYLLA_IMAGE` | `scylladb/scylla:2026.4.2` | ScyllaDB image. |
| `SCYLLA_SMP` | `4` | Shards the node starts with. |
| `SCYLLA_RESHARD` | `2` | Passed as `-scylla.reshard`. |
| `SCYLLA_NAME` | `gocql-shardaware-scylla` | Container name, contact point of the network run and `-scylla.container`. Cluster nodes are named `<SCYLLA_NAME>-1` to `-<SCYLLA_NODES>`. |
| `CQL_HOST_PORT` | `9042` | Host port the node's CQL port 9042 is published at. Change it when another process holds 9042. |
| `CQL_TLS_HOST_PORT` | `9142` | Host port the node's TLS CQL port 9142 is published at. |
| `METRICS_HOST_PORT` | `9180` | Host port the node's Prometheus port 9180 is published at. |
| `SHARD_AWARE_HOST_PORT` | `29042` | Host port the node's shard-aware port 19042 is published at. |
| `SHARD_AWARE_TLS_HOST_PORT` | `29142` | Host port the node's TLS shard-aware port 19142 is published at. |
| `SCYLLA_NODES` | `3` | Nodes `scylla-cluster-start` starts. |
| `SCYLLA_CLUSTER_SMP` | `2` | Shards of each cluster node. |
| `SCYLLA_CLUSTER_IOCBS` | `1000` | `--max-networking-io-control-blocks` of each cluster node. The nodes share the Docker VM's `fs.aio-max-nr`; with ScyllaDB's default of 50000 per shard, a second node fails to start with "Your system does not satisfy minimum AIO requirements". |
| `SCYLLA_DECOMMISSION` | `false` | Passed as `-scylla.decommission`. |
| `SCYLLA_START_TIMEOUT` | `300` | Seconds `scylla-start` waits for the node to accept CQL, and `scylla-cluster-start` for each node to join. The wait also ends when the node's container stops or ScyllaDB exits in it. |
| `DOCKER_NETWORK` | `gocql-shardaware` | Docker network of the node and the network run. |
| `RUNNER_IMAGE` | `docker:29.10.2-cli` | Image the network run executes the test binary in. It needs the Docker CLI to restart the node. |
| `GOARCH` | `go env GOARCH` | Architecture of the test binary for the network run. |

## Operations

**Health.** With shard awareness working, every node serves `ceil(NumConns/shards)`
connections per shard from each client. Check on a node:

```sql
SELECT address, port, shard_id FROM system.clients;
```

**Metrics.** The node's `scylla_storage_proxy_replica_cross_shard_ops` counter
(Prometheus port 9180) counts operations forwarded between shards, by
scheduling group. Client requests are counted in the groups of the service
levels, named `sl:<service level>`. Those should stay near zero while the client
is shard-aware. For tables with tablets they rise while a session learns the
tablets, after it starts and after tablets move:

```promql
sum by (scheduling_group_name) (rate(scylla_storage_proxy_replica_cross_shard_ops{scheduling_group_name=~"sl:.*"}[5m]))
```

The other groups count the node's own work, whatever its clients do: a 2026.4.2
node with four shards and no client connected adds about 390 a minute in
`main`. On the client, the driver's pool and this module log at warning level
when targeting degrades.

**Node restarts.** A restarting node refuses connections, so its pool cannot
reconnect. With the default `ConvictionPolicy` the driver marks the node down,
reconnects it every `ReconnectInterval`, and builds a new pool once it is back.
That pool learns the node's shards, which may have changed, from its first
connection, and targets the remaining shards. Until then, queries go to other
replicas. With a `ConvictionPolicy` that keeps the node up, the existing pool is
refilled by the next queries after the node is back, and rebuilds its layout if
the node's shard count changed.

**Failure modes and what to do:**

- **Log: "Pool stopped targeting connections at slots because a targeted connection landed in another slot"**
  - Cause: something between the client and the node rewrites source ports (NAT, a load balancer, a sidecar, Docker port forwarding).
  - Effect: the pool stops targeting for 5 minutes and relies on the node's balancing, so some shards may stay without a connection.
  - Check: whether the client reaches the nodes directly.
  - If it can't: run without the shard-aware port (`ConfigureRouting` instead of `Configure`) to stop the repeated attempts.
- **Log: "Shard-aware port could not be used, connecting to the regular port"**
  - Cause: port 19042 (19142 with TLS) is blocked, not published, or does not complete the TLS handshake (`err` names the handshake) while the regular port works.
  - Effect: for 5 minutes, connections to that node land on random shards.
  - Fix: open the port, check `native_shard_aware_transport_port` (`native_shard_aware_transport_port_ssl`) in `scylla.yaml`, and check that an `AddressTranslator` maps the shard-aware ports to where they are published.
- **Log: "Pool stopped targeting connections at slots because the handshake of a targeted connection failed"**
  - Cause: the shard-aware port accepted the connection, but what answers there does not complete the CQL handshake, for example a port forwarded to another service.
  - Effect: the pool reconnects untargeted at once and stops targeting the node for 5 minutes.
  - Fix: check where the shard-aware port is forwarded.
- **Dials fail with "cannot assign requested address" (`EADDRNOTAVAIL`)**
  - Cause: the `LocalAddr` IP of `WithNetDialer` (or `ClusterConfig.Dialer`) is not an address of this host. Shard-aware dials keep that IP.
  - Effect: each targeted dial gives up after 16 source ports; the regular-port dial fails the same way.
  - Fix: use an address of this host, or leave `LocalAddr` unset.
- **Log: "Connection pool filling failed … new connections kept landing in connection slots that were already full"**
  - Cause: without targeting, the node kept assigning new connections to shards that already had one.
  - Effect: the pool stops trying until `ReconnectInterval` (default 60s) and keeps serving through the shards it has.
  - Fix: restore targeting (see the two items above).
- **Log: "Pool rebuilt the host's connection layout because a new connection did not fit it"**
  - Cause: a node the pool was kept for (a `ConvictionPolicy` that did not mark it down) came back with a different `--smp`. This is expected after a resize. With the default policy a resized node gets a new pool instead, and this is not logged.
  - If it repeats: different processes answer on the same address, for example a proxy in front of several nodes. Shard awareness cannot work through such a proxy.
- **Log: "Ignoring malformed tablets of ScyllaDB nodes"**
  - Cause: a node sent a tablet this module cannot read, for example after a change of the protocol extension. It is logged once per session.
  - Effect: queries succeed, but those to tables with tablets go to arbitrary shards.
  - Fix: update this module, or report the logged error with the version of ScyllaDB.
- **Queries are not getting faster**
  - If the table uses tablets (`DESCRIBE KEYSPACE`), check that the node lists `TABLETS_ROUTING_V1` in its SUPPORTED options (both tested versions do), and that the session does not only run batches (see Limitations).
  - Check that the session does not use more tablets than `WithMaxTablets`: `SELECT count(*) FROM system.tablets`.
  - Check that `HostSelectionPolicy` is token-aware and that queries bind every partition key column.

## Security

- **TLS.** Shard-aware connections use the same TLS configuration as regular
  ones (`WithTLSConfig`), through the node's TLS shard-aware port. Server name
  verification uses the host name the driver knows the node by, unless the
  config sets `ServerName`. Every handshake is limited by the handshake timeout,
  so a peer that never answers cannot hold a dial. A handshake that fails on the
  shard-aware port falls back to the regular port, which verifies the node the
  same way; it never falls back to plain TCP.
- **Ports.** Source ports are bound in the unprivileged range 32768–65535 and
  need no elevated permissions. Ports in use are skipped.
- **Data from nodes.** The tablets a node sends are checked against the size of
  the response before memory is allocated for them, and their number is limited
  by `WithMaxTablets`.
- **Credentials.** The module handles no credentials; authentication is the
  driver's.
- **Integration tests.** `make test-integration-network` mounts the Docker
  daemon's socket into the test container so the restart tests can restart the
  node. That gives the container control of the Docker host. It runs only the
  test binary built from this repository; run it on development hosts only.

## Code map

| File | Contents |
|---|---|
| `shardaware.go` | `Policy`, parsing of the node's sharding options, `shardOf`, the per-node layout |
| `dialer.go` | `Dialer`: shard-aware port dialing, source-port selection, fallback and cool-down |
| `configure.go` | `Configure`, `ConfigureRouting`, their options and errors |
| `tablet.go` | A tablet, and parsing of the ones nodes send |
| `tabletcache.go` | The tablets a session knows: lookup, replacement and the limit |
| `tabletrouter.go` | Connects the tablets to the driver: startup option, response payloads, replicas, schema and host events |
| `tokens_test.go` | Token-to-shard vectors from `scylladb/gocql` (see `NOTICE`) |
| `*_test.go` | Unit tests |
| `integration_test.go` | Tests against ScyllaDB nodes (`-tags integration`), including restarts and TLS through `docker exec` |
| `tablets_integration_test.go` | Tests of tables with tablets, checked against `system.tablets` |
| `Makefile` | ScyllaDB container and integration test targets |
