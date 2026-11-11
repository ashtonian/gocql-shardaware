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
	ErrHostDialerSet = errors.New("shardaware: ClusterConfig.HostDialer is already set; use shardaware.Policy() alone to route without the shard-aware port")
	// ErrDialerNotNet is returned by Configure when the cluster's Dialer is
	// not a *net.Dialer, so it cannot choose source ports.
	ErrDialerNotNet = errors.New("shardaware: ClusterConfig.Dialer must be a *net.Dialer to choose source ports; use shardaware.Policy() alone to route without the shard-aware port")
	// ErrTLSConfigRequired is returned by Configure when the cluster uses
	// SslOpts, which the driver ignores once a HostDialer is set.
	ErrTLSConfigRequired = errors.New("shardaware: ClusterConfig.SslOpts is ignored with a HostDialer; pass the TLS configuration with shardaware.WithTLSConfig")
)

// Configure makes cluster route queries to the shard that owns their data and
// connect to every shard through the shard-aware port: it sets
// cluster.PoolConfig.ConnSelectionPolicy to Policy() and cluster.HostDialer to
// a Dialer.
//
// The Dialer uses cluster.Dialer if it is a *net.Dialer, and otherwise a
// net.Dialer with cluster.ConnectTimeout and cluster.SocketKeepalive, like the
// driver's default dialer. It limits TLS handshakes to cluster.ConnectTimeout
// and logs to cluster.Logger. opts are applied after these defaults.
//
// Queries are routed by token only when cluster.PoolConfig.HostSelectionPolicy
// is a gocql.TokenAwareHostPolicy.
func Configure(cluster *gocql.ClusterConfig, opts ...DialerOption) error {
	if cluster.HostDialer != nil {
		return ErrHostDialerSet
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

	dialer := NewDialer(append(defaults, opts...)...)
	if cluster.SslOpts != nil && dialer.tlsConfig == nil {
		return ErrTLSConfigRequired
	}

	cluster.PoolConfig.ConnSelectionPolicy = Policy()
	cluster.HostDialer = dialer
	return nil
}
