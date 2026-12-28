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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testNode listens on a regular port and a shard-aware port of 127.0.0.1, and
// reports the source port of every connection it accepts.
type testNode struct {
	regular, shardAware net.Listener
	accepted            chan acceptedConn
}

type acceptedConn struct {
	shardAware bool
	sourcePort int
}

func newTestNode(t *testing.T) *testNode {
	t.Helper()
	n := &testNode{accepted: make(chan acceptedConn, 16)}
	var err error
	n.regular, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	n.shardAware, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() {
		n.regular.Close()
		n.shardAware.Close()
	})
	go n.accept(n.regular, false)
	go n.accept(n.shardAware, true)
	return n
}

func (n *testNode) accept(l net.Listener, shardAware bool) {
	for {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		n.accepted <- acceptedConn{shardAware: shardAware, sourcePort: conn.RemoteAddr().(*net.TCPAddr).Port}
		conn.Close()
	}
}

func port(l net.Listener) int {
	return l.Addr().(*net.TCPAddr).Port
}

func (n *testNode) host(t *testing.T) *gocql.HostInfo {
	t.Helper()
	host, err := gocql.NewHostInfoFromAddrPort(net.IPv4(127, 0, 0, 1), port(n.regular))
	require.NoError(t, err)
	return host
}

func (n *testNode) target(slot, slots int) gocql.DialTarget {
	supported := scyllaOptions(0, slots, 12)
	supported[keyShardAwarePort] = []string{strconv.Itoa(port(n.shardAware))}
	return gocql.DialTarget{Slot: slot, Slots: slots, Supported: supported}
}

func (n *testNode) next(t *testing.T) acceptedConn {
	t.Helper()
	select {
	case c := <-n.accepted:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("no connection accepted")
		return acceptedConn{}
	}
}

func TestDialerDialHostTarget(t *testing.T) {
	node := newTestNode(t)
	host := node.host(t)
	d := NewDialer()

	for shard := 0; shard < 4; shard++ {
		dialed, err := d.DialHostTarget(context.Background(), host, node.target(shard, 4))
		require.NoError(t, err)
		dialed.Conn.Close()

		assert.True(t, dialed.Targeted)
		accepted := node.next(t)
		assert.True(t, accepted.shardAware)
		assert.Equal(t, shard, accepted.sourcePort%4, "the source port selects the shard")
		assert.GreaterOrEqual(t, accepted.sourcePort, minSourcePort)
	}
}

func TestDialerSkipsSourcePortsInUse(t *testing.T) {
	node := newTestNode(t)
	host := node.host(t)
	d := NewDialer()
	// Take the first free source port that selects shard 1 of 4. Earlier
	// source ports may be in use, or in TIME_WAIT from earlier connections.
	var busy net.Listener
	for p := minSourcePort + 1; busy == nil && p <= maxSourcePort; p += 4 {
		busy, _ = net.Listen("tcp", ":"+strconv.Itoa(p))
	}
	require.NotNil(t, busy)
	defer busy.Close()
	busyPort := busy.Addr().(*net.TCPAddr).Port

	dialed, err := d.DialHostTarget(context.Background(), host, node.target(1, 4))
	require.NoError(t, err)
	dialed.Conn.Close()

	assert.True(t, dialed.Targeted)
	sourcePort := node.next(t).sourcePort
	assert.Greater(t, sourcePort, busyPort)
	assert.Equal(t, 1, sourcePort%4)
}

func TestDialerFallsBackToRegularPort(t *testing.T) {
	tests := []struct {
		name   string
		target func(*testNode) gocql.DialTarget
	}{
		{name: "no shard-aware port", target: func(n *testNode) gocql.DialTarget {
			target := n.target(1, 4)
			delete(target.Supported, keyShardAwarePort)
			return target
		}},
		{name: "invalid slot", target: func(n *testNode) gocql.DialTarget { return n.target(4, 4) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newTestNode(t)
			d := NewDialer()

			dialed, err := d.DialHostTarget(context.Background(), node.host(t), tt.target(node))
			require.NoError(t, err)
			dialed.Conn.Close()

			assert.False(t, dialed.Targeted)
			assert.False(t, node.next(t).shardAware)
		})
	}
}

// dialCounter counts the dials of a net.Dialer by address.
type dialCounter struct {
	mu    sync.Mutex
	dials map[string]int
}

func (c *dialCounter) netDialer() *net.Dialer {
	return &net.Dialer{Control: func(_, address string, _ syscall.RawConn) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.dials == nil {
			c.dials = map[string]int{}
		}
		c.dials[address]++
		return nil
	}}
}

func (c *dialCounter) count(l net.Listener) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dials[l.Addr().String()]
}

func TestDialerStopsDialingUnreachableShardAwarePort(t *testing.T) {
	node := newTestNode(t)
	host := node.host(t)
	target := node.target(1, 4)
	node.shardAware.Close()

	now := time.Unix(1000, 0)
	var dials dialCounter
	d := NewDialer(WithNetDialer(dials.netDialer()))
	d.now = func() time.Time { return now }

	// A dial may try several source ports: one still in TIME_WAIT from an
	// earlier test is skipped.
	var afterFirst int
	for i := 0; i < 2; i++ {
		dialed, err := d.DialHostTarget(context.Background(), host, target)
		require.NoError(t, err)
		dialed.Conn.Close()
		assert.False(t, dialed.Targeted)
		assert.False(t, node.next(t).shardAware)
		if i == 0 {
			afterFirst = dials.count(node.shardAware)
			require.NotZero(t, afterFirst, "the first dial tries the shard-aware port")
		}
	}
	assert.Equal(t, afterFirst, dials.count(node.shardAware), "the shard-aware port is not dialed again during the cool-down")

	// Once the cool-down is over, the shard-aware port is dialed again.
	now = now.Add(unreachableCooldown)
	reopened, err := net.Listen("tcp", node.shardAware.Addr().String())
	require.NoError(t, err)
	node.shardAware = reopened
	go node.accept(reopened, true)

	dialed, err := d.DialHostTarget(context.Background(), host, target)
	require.NoError(t, err)
	dialed.Conn.Close()
	assert.True(t, dialed.Targeted)
	assert.True(t, node.next(t).shardAware)
}

func TestDialerDoesNotBlameShardAwarePortWhenNodeIsDown(t *testing.T) {
	node := newTestNode(t)
	host := node.host(t)
	target := node.target(1, 4)
	node.regular.Close()
	node.shardAware.Close()
	d := NewDialer()

	_, err := d.DialHostTarget(context.Background(), host, target)

	assert.Error(t, err)
	unreachable := 0
	d.unreachable.Range(func(any, any) bool { unreachable++; return true })
	assert.Zero(t, unreachable)
}

func TestDialerKeepsLocalAddrIP(t *testing.T) {
	node := newTestNode(t)
	var dials dialCounter
	netDialer := dials.netDialer()
	// No interface of the host has this documentation address, so binding to
	// it fails.
	netDialer.LocalAddr = &net.TCPAddr{IP: net.ParseIP("192.0.2.1")}
	d := NewDialer(WithNetDialer(netDialer))

	_, err := d.DialHostTarget(context.Background(), node.host(t), node.target(1, 4))

	assert.ErrorIs(t, err, syscall.EADDRNOTAVAIL, "connections are made from the configured IP address")
	assert.Equal(t, maxAddrNotAvailable, dials.count(node.shardAware),
		"the dialer stops trying source ports once the local address proves unavailable")
	select {
	case accepted := <-node.accepted:
		t.Fatalf("a connection from another IP address was accepted: %+v", accepted)
	default:
	}
}

func testServerTLS(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
}

// tlsTestNode serves TLS on its regular port, and lets serve handle the
// connections to its shard-aware port.
type tlsTestNode struct {
	host       *gocql.HostInfo
	target     gocql.DialTarget
	shardAware net.Listener
	accepts    atomic.Int32
}

func newTLSTestNode(t *testing.T, serve func(net.Conn)) *tlsTestNode {
	t.Helper()
	regular, err := tls.Listen("tcp", "127.0.0.1:0", testServerTLS(t))
	require.NoError(t, err)
	t.Cleanup(func() { regular.Close() })
	go func() {
		for {
			conn, err := regular.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_ = conn.(*tls.Conn).Handshake()
			}()
		}
	}()

	n := &tlsTestNode{}
	n.shardAware, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { n.shardAware.Close() })
	go func() {
		for {
			conn, err := n.shardAware.Accept()
			if err != nil {
				return
			}
			n.accepts.Add(1)
			go serve(conn)
		}
	}()

	n.host, err = gocql.NewHostInfoFromAddrPort(net.IPv4(127, 0, 0, 1), port(regular))
	require.NoError(t, err)
	supported := scyllaOptions(0, 4, 12)
	supported[keyShardAwarePortTLS] = []string{strconv.Itoa(port(n.shardAware))}
	n.target = gocql.DialTarget{Slot: 1, Slots: 4, Supported: supported}
	return n
}

func TestDialerFallsBackWhenShardAwareTLSHandshakeFails(t *testing.T) {
	// The shard-aware port accepts connections and closes them, as a port
	// forwarded to another service might.
	node := newTLSTestNode(t, func(conn net.Conn) { conn.Close() })
	d := NewDialer(WithTLSConfig(&tls.Config{InsecureSkipVerify: true}))

	for i := 0; i < 3; i++ {
		dialed, err := d.DialHostTarget(context.Background(), node.host, node.target)
		require.NoError(t, err, "dial %d falls back to the regular port", i)
		dialed.Conn.Close()
		assert.False(t, dialed.Targeted)
	}
	assert.EqualValues(t, 1, node.accepts.Load(), "the shard-aware port is not dialed again during the cool-down")
}

func TestDialerLimitsTLSHandshake(t *testing.T) {
	// The shard-aware port accepts connections and never answers.
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	node := newTLSTestNode(t, func(conn net.Conn) {
		<-release
		conn.Close()
	})
	d := NewDialer(WithTLSConfig(&tls.Config{InsecureSkipVerify: true}), WithHandshakeTimeout(500*time.Millisecond))

	type result struct {
		dialed *gocql.DialedHost
		err    error
	}
	dialed := make(chan result, 1)
	go func() {
		conn, err := d.DialHostTarget(context.Background(), node.host, node.target)
		dialed <- result{conn, err}
	}()
	select {
	case r := <-dialed:
		require.NoError(t, r.err, "the dial falls back to the regular port")
		r.dialed.Conn.Close()
		assert.False(t, r.dialed.Targeted)
	case <-time.After(10 * time.Second):
		t.Fatal("the TLS handshake with the shard-aware port was not limited")
	}
}
