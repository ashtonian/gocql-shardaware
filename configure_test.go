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
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type otherDialer struct{}

func (otherDialer) DialContext(context.Context, string, string) (net.Conn, error) { return nil, nil }

type otherHostDialer struct{}

func (otherHostDialer) DialHost(context.Context, *gocql.HostInfo) (*gocql.DialedHost, error) {
	return nil, nil
}

func TestConfigure(t *testing.T) {
	t.Run("defaults follow the cluster", func(t *testing.T) {
		cluster := gocql.NewCluster("127.0.0.1")
		cluster.ConnectTimeout = 3 * time.Second
		cluster.SocketKeepalive = 7 * time.Second

		require.NoError(t, Configure(cluster))

		assert.Equal(t, Policy(), cluster.PoolConfig.ConnSelectionPolicy)
		d, ok := cluster.HostDialer.(*Dialer)
		require.True(t, ok)
		assert.Equal(t, 3*time.Second, d.dialer.Timeout)
		assert.Equal(t, 7*time.Second, d.dialer.KeepAlive)
		assert.Equal(t, 3*time.Second, d.handshakeTimeout)
		assert.Nil(t, d.tlsConfig)
	})

	t.Run("cluster net.Dialer is used", func(t *testing.T) {
		cluster := gocql.NewCluster("127.0.0.1")
		cluster.Dialer = &net.Dialer{Timeout: time.Minute}

		require.NoError(t, Configure(cluster))

		assert.Equal(t, time.Minute, cluster.HostDialer.(*Dialer).dialer.Timeout)
	})

	t.Run("TLS configuration", func(t *testing.T) {
		cluster := gocql.NewCluster("127.0.0.1")
		cluster.SslOpts = &gocql.SslOptions{EnableHostVerification: true}
		config := &tls.Config{ServerName: "scylla"}

		require.NoError(t, Configure(cluster, WithTLSConfig(config)))

		assert.Same(t, config, cluster.HostDialer.(*Dialer).tlsConfig)
	})

	errorTests := []struct {
		name    string
		cluster func(*gocql.ClusterConfig)
		want    error
	}{
		{name: "host dialer already set", cluster: func(c *gocql.ClusterConfig) { c.HostDialer = otherHostDialer{} }, want: ErrHostDialerSet},
		{name: "dialer that cannot choose source ports", cluster: func(c *gocql.ClusterConfig) { c.Dialer = otherDialer{} }, want: ErrDialerNotNet},
		{name: "SslOpts without TLS configuration", cluster: func(c *gocql.ClusterConfig) { c.SslOpts = &gocql.SslOptions{} }, want: ErrTLSConfigRequired},
	}
	for _, tt := range errorTests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := gocql.NewCluster("127.0.0.1")
			tt.cluster(cluster)
			before := cluster.PoolConfig.ConnSelectionPolicy

			assert.ErrorIs(t, Configure(cluster), tt.want)
			assert.Equal(t, before, cluster.PoolConfig.ConnSelectionPolicy, "a failed Configure changes nothing")
		})
	}
}
