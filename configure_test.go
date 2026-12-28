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

		assert.IsType(t, policy{}, cluster.PoolConfig.ConnSelectionPolicy)
		assert.IsType(t, &tabletRouter{}, cluster.PoolConfig.ReplicaLocator)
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
		opts    []Option
		want    error
	}{
		{name: "replica locator already set", cluster: func(c *gocql.ClusterConfig) { c.PoolConfig.ReplicaLocator = otherReplicaLocator{} }, want: ErrReplicaLocatorSet},
		{name: "no tablets", cluster: func(*gocql.ClusterConfig) {}, opts: []Option{WithMaxTablets(0)}, want: ErrMaxTablets},
		{name: "host dialer already set", cluster: func(c *gocql.ClusterConfig) { c.HostDialer = otherHostDialer{} }, want: ErrHostDialerSet},
		{name: "dialer that cannot choose source ports", cluster: func(c *gocql.ClusterConfig) { c.Dialer = otherDialer{} }, want: ErrDialerNotNet},
		{name: "SslOpts without TLS configuration", cluster: func(c *gocql.ClusterConfig) { c.SslOpts = &gocql.SslOptions{} }, want: ErrTLSConfigRequired},
	}
	for _, tt := range errorTests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := gocql.NewCluster("127.0.0.1")
			tt.cluster(cluster)
			before := *cluster

			assert.ErrorIs(t, Configure(cluster, tt.opts...), tt.want)
			assert.Equal(t, before.PoolConfig, cluster.PoolConfig, "a failed Configure changes nothing")
			assert.Equal(t, before.HostDialer, cluster.HostDialer, "a failed Configure changes nothing")
			assert.Equal(t, before.Metadata, cluster.Metadata, "a failed Configure changes nothing")
		})
	}
}

type otherReplicaLocator struct{}

func (otherReplicaLocator) LocateReplicas(gocql.ReplicaRequest) gocql.Replicas {
	return gocql.Replicas{}
}

// events records the events that reach the listeners of an application.
type events struct {
	names []string
}

func (e *events) OnResponsePayload(gocql.ResponsePayloadEvent) { e.names = append(e.names, "payload") }

func (e *events) OnKeyspaceCreated(gocql.OnKeyspaceCreatedEvent) {}
func (e *events) OnKeyspaceUpdated(gocql.OnKeyspaceUpdatedEvent) {}
func (e *events) OnKeyspaceDropped(gocql.OnKeyspaceDroppedEvent) {
	e.names = append(e.names, "keyspace")
}

func (e *events) OnTableCreated(gocql.OnTableCreatedEvent) {}
func (e *events) OnTableUpdated(gocql.OnTableUpdatedEvent) {}
func (e *events) OnTableDropped(gocql.OnTableDroppedEvent) { e.names = append(e.names, "table") }

func (e *events) OnNewHost(gocql.NewHostEvent)         {}
func (e *events) OnRemovedHost(gocql.RemovedHostEvent) { e.names = append(e.names, "host") }

func TestConfigureRoutingKeepsConfiguredFunctions(t *testing.T) {
	cluster := gocql.NewCluster("127.0.0.1")
	cluster.Metadata.CacheMode = gocql.Full
	cluster.StartupOptions = func(*gocql.HostInfo, map[string][]string) map[string]string {
		return map[string]string{"CLIENT_ID": "a"}
	}
	received := &events{}
	cluster.ResponsePayloadListener = received
	cluster.Metadata.SchemaListener.KeyspaceChangeListener = received
	cluster.Metadata.SchemaListener.TableChangeListener = received
	cluster.Metadata.HostListener.TopologyChangeListener = received

	require.NoError(t, ConfigureRouting(cluster))
	assert.Nil(t, cluster.HostDialer)

	host := &gocql.HostInfo{}
	supported := map[string][]string{keyTabletsRouting: {""}}
	assert.Equal(t, map[string]string{"CLIENT_ID": "a", keyTabletsRouting: ""}, cluster.StartupOptions(host, supported))
	assert.Equal(t, map[string]string{"CLIENT_ID": "a"}, cluster.StartupOptions(host, nil), "a node without tablets")

	router := cluster.PoolConfig.ReplicaLocator.(*tabletRouter)
	learned := newTablet(0, 10, 1)
	cluster.ResponsePayloadListener.OnResponsePayload(responseWith(tabletsPayload, encodeTablet(learned)))
	assert.Equal(t, 1, router.cache.len())

	table := &gocql.TableMetadata{Keyspace: testTable.keyspace, Name: testTable.table}
	cluster.Metadata.SchemaListener.TableChangeListener.OnTableDropped(gocql.OnTableDroppedEvent{Table: table})
	assert.Zero(t, router.cache.len())

	router.cache.add(testTable, learned)
	keyspace := &gocql.KeyspaceMetadata{Name: testTable.keyspace}
	cluster.Metadata.SchemaListener.KeyspaceChangeListener.OnKeyspaceDropped(gocql.OnKeyspaceDroppedEvent{Keyspace: keyspace})
	assert.Zero(t, router.cache.len())

	cluster.Metadata.HostListener.TopologyChangeListener.OnRemovedHost(gocql.RemovedHostEvent{Host: host})
	assert.Equal(t, []string{"payload", "table", "keyspace", "host"}, received.names)
}

// The driver refuses to create a session with listeners that its metadata cache
// mode cannot notify.
func TestConfigureRoutingFollowsMetadataCacheMode(t *testing.T) {
	for _, tt := range []struct {
		name      string
		mode      gocql.MetadataCacheMode
		keyspaces bool
		tables    bool
	}{
		{name: "full", mode: gocql.Full, keyspaces: true, tables: true},
		{name: "keyspaces", mode: gocql.KeyspaceOnly, keyspaces: true},
		{name: "disabled", mode: gocql.Disabled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cluster := gocql.NewCluster("127.0.0.1")
			cluster.Metadata.CacheMode = tt.mode

			require.NoError(t, ConfigureRouting(cluster))

			assert.Equal(t, tt.keyspaces, cluster.Metadata.SchemaListener.KeyspaceChangeListener != nil)
			assert.Equal(t, tt.tables, cluster.Metadata.SchemaListener.TableChangeListener != nil)
			assert.NotNil(t, cluster.Metadata.HostListener.TopologyChangeListener)
		})
	}
}
