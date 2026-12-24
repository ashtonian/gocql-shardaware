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
	"errors"
	"net"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

var (
	// ErrHostDialerSet is returned by Configure when the cluster already has a
	// HostDialer, which the Dialer would replace.
	ErrHostDialerSet = errors.New("shardaware: ClusterConfig.HostDialer is already set; use shardaware.ConfigureRouting to route without the shard-aware port")
	// ErrDialerNotNet is returned by Configure when the cluster's Dialer is
	// not a *net.Dialer, so it cannot choose source ports.
	ErrDialerNotNet = errors.New("shardaware: ClusterConfig.Dialer must be a *net.Dialer to choose source ports; use shardaware.ConfigureRouting to route without the shard-aware port")
	// ErrTLSConfigRequired is returned by Configure when the cluster uses
	// SslOpts, which the driver ignores once a HostDialer is set.
	ErrTLSConfigRequired = errors.New("shardaware: ClusterConfig.SslOpts is ignored with a HostDialer; pass the TLS configuration with shardaware.WithTLSConfig")
	// ErrReplicaLocatorSet is returned by Configure and ConfigureRouting when
	// the cluster already has a ReplicaLocator, which would be replaced.
	ErrReplicaLocatorSet = errors.New("shardaware: ClusterConfig.PoolConfig.ReplicaLocator is already set")
	// ErrMaxTablets is returned by Configure and ConfigureRouting when
	// WithMaxTablets is given less than 1.
	ErrMaxTablets = errors.New("shardaware: WithMaxTablets must be at least 1")
)

// Option configures Configure. It is a DialerOption or a RoutingOption.
type Option interface {
	apply(*options)
}

type options struct {
	dialer  []DialerOption
	routing []RoutingOption
}

func (o DialerOption) apply(opts *options)  { opts.dialer = append(opts.dialer, o) }
func (o RoutingOption) apply(opts *options) { opts.routing = append(opts.routing, o) }

// RoutingOption configures how ConfigureRouting routes queries.
type RoutingOption func(*routing)

type routing struct {
	maxTablets int
}

// WithMaxTablets sets how many tablets the session remembers, 262144 by
// default, which takes about 35 MB with three replicas. A session that needs
// more forgets the tables it no longer uses, or all of them if it uses all, and
// learns their tablets again.
func WithMaxTablets(n int) RoutingOption {
	return func(r *routing) { r.maxTablets = n }
}

// Configure makes cluster route queries to the shard that owns their data and
// connect to every shard through the shard-aware port. It calls
// ConfigureRouting and sets cluster.HostDialer to a Dialer.
//
// The Dialer uses cluster.Dialer if it is a *net.Dialer, and otherwise a
// net.Dialer with cluster.ConnectTimeout and cluster.SocketKeepalive, like the
// driver's default dialer. It limits TLS handshakes to cluster.ConnectTimeout
// and logs to cluster.Logger. DialerOptions are applied after these defaults.
func Configure(cluster *gocql.ClusterConfig, opts ...Option) error {
	if cluster.HostDialer != nil {
		return ErrHostDialerSet
	}
	var given options
	for _, opt := range opts {
		opt.apply(&given)
	}

	netDialer := &net.Dialer{Timeout: cluster.ConnectTimeout}
	if cluster.SocketKeepalive > 0 {
		netDialer.KeepAlive = cluster.SocketKeepalive
	}
	defaults := []DialerOption{WithNetDialer(netDialer)}
	if cluster.Dialer != nil {
		netDialer, ok := cluster.Dialer.(*net.Dialer)
		if !ok {
			return ErrDialerNotNet
		}
		defaults = []DialerOption{WithNetDialer(netDialer)}
	}
	defaults = append(defaults, WithHandshakeTimeout(cluster.ConnectTimeout))
	if cluster.Logger != nil {
		defaults = append(defaults, WithLogger(cluster.Logger))
	}

	dialer := NewDialer(append(defaults, given.dialer...)...)
	if cluster.SslOpts != nil && dialer.tlsConfig == nil {
		return ErrTLSConfigRequired
	}

	err := ConfigureRouting(cluster, given.routing...)
	if err != nil {
		return err
	}
	cluster.HostDialer = dialer
	return nil
}

// ConfigureRouting makes cluster route queries to the node and shard that own
// their data, over whichever connections it has: it does everything that
// Configure does except for setting cluster.HostDialer.
//
// It sets cluster.PoolConfig.ConnSelectionPolicy and ReplicaLocator, and adds to
// cluster.StartupOptions, ResponsePayloadListener and the listeners of
// cluster.Metadata, which keep the functions and listeners they have. Set those
// and cluster.Metadata.CacheMode before calling it. Sessions created from the
// same configuration share the tablets they learn.
//
// Queries are routed by token only when cluster.PoolConfig.HostSelectionPolicy
// is a gocql.TokenAwareHostPolicy.
func ConfigureRouting(cluster *gocql.ClusterConfig, opts ...RoutingOption) error {
	if cluster.PoolConfig.ReplicaLocator != nil {
		return ErrReplicaLocatorSet
	}
	r := routing{maxTablets: defaultMaxTablets}
	for _, opt := range opts {
		opt(&r)
	}
	if r.maxTablets < 1 {
		return ErrMaxTablets
	}

	cache := newTabletCache(r.maxTablets)
	router := &tabletRouter{cache: cache, logger: cluster.Logger}
	cluster.PoolConfig.ConnSelectionPolicy = policy{tablets: cache}
	cluster.PoolConfig.ReplicaLocator = router
	addStartupOptions(cluster, router.startupOptions)
	addPayloadListener(cluster, router)
	addEventListeners(cluster, router)
	return nil
}

func addStartupOptions(cluster *gocql.ClusterConfig, added func(*gocql.HostInfo, map[string][]string) map[string]string) {
	configured := cluster.StartupOptions
	if configured == nil {
		cluster.StartupOptions = added
		return
	}
	cluster.StartupOptions = func(host *gocql.HostInfo, supported map[string][]string) map[string]string {
		merged := map[string]string{}
		for name, value := range configured(host, supported) {
			merged[name] = value
		}
		for name, value := range added(host, supported) {
			merged[name] = value
		}
		return merged
	}
}

// payloadListeners notifies several listeners.
type payloadListeners []gocql.ResponsePayloadListener

func (l payloadListeners) OnResponsePayload(event gocql.ResponsePayloadEvent) {
	for _, listener := range l {
		listener.OnResponsePayload(event)
	}
}

func addPayloadListener(cluster *gocql.ClusterConfig, added gocql.ResponsePayloadListener) {
	configured := cluster.ResponsePayloadListener
	if configured == nil {
		cluster.ResponsePayloadListener = added
		return
	}
	cluster.ResponsePayloadListener = payloadListeners{configured, added}
}

// addEventListeners registers router for the events that make its tablets
// outdated, as far as the driver raises them: it does not cache tables in the
// KeyspaceOnly mode, nor keyspaces in the Disabled mode, and refuses listeners
// for them.
func addEventListeners(cluster *gocql.ClusterConfig, router *tabletRouter) {
	hosts := &cluster.Metadata.HostListener
	topology := []gocql.TopologyChangeListener{router}
	if hosts.TopologyChangeListener != nil {
		topology = append(topology, hosts.TopologyChangeListener)
	}
	hosts.TopologyChangeListener = gocql.HostListenersMux{TopologyChangeListeners: topology}

	schema := &cluster.Metadata.SchemaListener
	mode := cluster.Metadata.CacheMode
	if mode == gocql.Full || mode == gocql.KeyspaceOnly {
		keyspaces := []gocql.KeyspaceChangeListener{router}
		if schema.KeyspaceChangeListener != nil {
			keyspaces = append(keyspaces, schema.KeyspaceChangeListener)
		}
		schema.KeyspaceChangeListener = gocql.SchemaListenersMux{Keyspaces: keyspaces}
	}
	if mode == gocql.Full {
		tables := []gocql.TableChangeListener{router}
		if schema.TableChangeListener != nil {
			tables = append(tables, schema.TableChangeListener)
		}
		schema.TableChangeListener = gocql.SchemaListenersMux{Tables: tables}
	}
}
