# gocql-shardaware

Shard-aware query routing for ScyllaDB with
[`github.com/apache/cassandra-gocql-driver/v2`](https://github.com/apache/cassandra-gocql-driver).

> **Status:** prototype. It depends on driver APIs (`ConnSelectionPolicy`,
> `HostLayout`, `TargetedHostDialer`) that are proposed upstream and not yet
> released. `go.mod` replaces the driver with the local fork at
> `../ashtonian-cassandra-gocql-driver` until a release ships them.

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
- **`Configure()`** sets both on a `gocql.ClusterConfig`.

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

### Limitations

- **Tablets.** On keyspaces that use tablets (the default for new keyspaces
  since ScyllaDB 2025.1), a partition's shard comes from the tablet map, not
  from the node's sharding algorithm. Queries to those keyspaces are routed to
  an arbitrary shard. That is no worse than without this module, and no
  better. Keyspaces created with `tablets = {'enabled': false}` get the full
  benefit.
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
| `SslOpts` | `*gocql.SslOptions` | `nil` | Ignored by the driver once a `HostDialer` is set. If set, pass the TLS configuration with `WithTLSConfig` (otherwise `ErrTLSConfigRequired`). |
| `Logger` | `gocql.StructuredLogger` | driver default | Receives the dialer's warnings. |
| `AddressTranslator` | `gocql.AddressTranslator` | `nil` | Applied to the shard-aware ports too: the dialer asks the driver (`HostInfo.ConnectAddressForPort`) where to reach them, so a translator that maps each node to its own ports must map the shard-aware ports as well. |
| `ReconnectInterval` | `time.Duration` | `60s` | How long the pool waits before trying again to fill shards that new connections never landed on. |

Dialer options (`NewDialer(opts...)`, or as extra `Configure` arguments):

| Option | Default | Effect |
|---|---|---|
| `WithNetDialer(*net.Dialer)` | zero `net.Dialer` | Timeout, keep-alive and local address for every dial. For shard-aware dials the port of its `LocalAddr` is overridden and its IP address is kept. |
| `WithTLSConfig(*tls.Config)` | none (plain TCP) | Establish TLS sessions, and use the node's TLS shard-aware port (`SCYLLA_SHARD_AWARE_PORT_SSL`). |
| `WithHandshakeTimeout(time.Duration)` | `11s`; `Configure` uses `ConnectTimeout` | Limit of every TLS handshake. `0` means no limit. |
| `WithLogger(gocql.StructuredLogger)` | discard | Where the dialer reports falling back to the regular port. |

Fixed behaviour:

| Behaviour | Value | Where |
|---|---|---|
| Source port range for shard-aware dials | 32768–65535 | `dialer.go` |
| Cool-down after the shard-aware port is unreachable, or fails the TLS handshake, while the regular port works | 5 minutes, per shard-aware address | `dialer.go` |
| Source ports tried after `EADDRNOTAVAIL` before a dial gives up | 16 | `dialer.go` |
| Cool-down after a targeted connection lands on another shard (NAT) or fails its CQL handshake | 5 minutes, per node | driver pool |
| Spare connections kept while shards are missing | 2 × shards per node | driver pool |
| Largest shard count used | 4096 (`gocql.MaxHostLayoutSlots`); a node reporting more gets a single slot | `shardaware.go` |

To route queries to shards without the shard-aware port, for example behind a
proxy or with a custom `Dialer`, set only the policy:

```go
cluster.PoolConfig.ConnSelectionPolicy = shardaware.Policy()
```

The pool then opens connections until every shard has one. A ScyllaDB node
assigns each new connection to its least connected shard.

## External dependencies

| Dependency | Version | Purpose |
|---|---|---|
| `github.com/apache/cassandra-gocql-driver/v2` | unreleased (local fork through a `replace` directive in `go.mod`; `GOWORK=off` builds) | Driver, `ConnSelectionPolicy`, `TargetedHostDialer` and `HostInfo.ConnectAddressForPort` APIs |
| `github.com/stretchr/testify` | v1.12.1 | Tests |
| ScyllaDB | 2026.3.5 tested | Server. Any version that reports the sharding SUPPORTED options and the shard-aware port. |
| Docker | — | Integration tests only |

## API

| Identifier | Description |
|---|---|
| `Policy() gocql.ConnSelectionPolicy` | One slot per shard; prefers the shard of the query's Murmur3 token. |
| `NewDialer(...DialerOption) *Dialer` | Shard-aware `gocql.TargetedHostDialer`. |
| `(*Dialer).DialHost` | Connects to the node's regular port. |
| `(*Dialer).DialHostTarget` | Connects to the requested shard through the shard-aware port, falling back to the regular port. |
| `Configure(*gocql.ClusterConfig, ...DialerOption) error` | Sets `PoolConfig.ConnSelectionPolicy` and `HostDialer`. On error, the config is left unchanged. |
| `ErrHostDialerSet`, `ErrDialerNotNet`, `ErrTLSConfigRequired` | `Configure` errors, for `errors.Is`. |

## Build, run, test

```sh
make lint                       # go vet (unit and integration tags) + gofmt
make test-race                  # unit tests, including 10,000 token-to-shard vectors

make scylla-start               # one ScyllaDB node, --smp 4, on Docker network gocql-shardaware
make test-integration-network   # tests from a container on that network: shard targeting, routing, cross-shard ops
make test-integration-nat       # tests from this host through Docker port forwarding: NAT fallback
make scylla-stop
```

The `network` run is the meaningful one for shard targeting. Docker Desktop's
port forwarding rewrites source ports, so from the host every targeted
connection lands on a random shard. The `nat` run checks that the driver
detects this and keeps working.

Integration test flags: `-scylla.hosts` (contact points), `-scylla.shards`
(the node's `--smp`), `-scylla.metrics` (Prometheus URL for the cross-shard
test), `-scylla.nat`.

## Operations

**Health.** With shard awareness working, every node serves `ceil(NumConns/shards)`
connections per shard from each client. Check on a node:

```sql
SELECT address, port, shard_id FROM system.clients;
```

**Metrics.** The node's `scylla_storage_proxy_replica_cross_shard_ops` counter
(Prometheus port 9180) counts operations forwarded between shards. For a vnode
keyspace it should stay near zero while the client is shard-aware. On the
client, the driver's pool and this module log at warning level when targeting
degrades.

**Failure modes and what to do:**

- **Log: "Pool stopped targeting connections at slots because a targeted connection landed in another slot"**
  - Cause: something between the client and the node rewrites source ports (NAT, a load balancer, a sidecar, Docker port forwarding).
  - Effect: the pool stops targeting for 5 minutes and relies on the node's balancing, so some shards may stay without a connection.
  - Check: whether the client reaches the nodes directly.
  - If it can't: run without the shard-aware port (`PoolConfig.ConnSelectionPolicy = shardaware.Policy()`, no `Configure`) to stop the repeated attempts.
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
- **Log: "Pool rebuilt the host's connection layout"**
  - Cause: the node restarted with a different `--smp`. This is expected after a resize.
  - If it repeats: different processes answer on the same address, for example a proxy in front of several nodes. Shard awareness cannot work through such a proxy.
- **Queries are not getting faster**
  - Check that the keyspace does not use tablets (`DESCRIBE KEYSPACE`).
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
- **Credentials.** The module handles no credentials; authentication is the
  driver's.

## Code map

| File | Contents |
|---|---|
| `shardaware.go` | `Policy`, parsing of the node's sharding options, `shardOf`, the per-node layout |
| `dialer.go` | `Dialer`: shard-aware port dialing, source-port selection, fallback and cool-down |
| `configure.go` | `Configure` and its errors |
| `tokens_test.go` | Token-to-shard vectors from `scylladb/gocql` (see `NOTICE`) |
| `*_test.go` | Unit tests |
| `integration_test.go` | Tests against a ScyllaDB node (`-tags integration`) |
| `Makefile` | ScyllaDB container and integration test targets |
