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
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"syscall"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// A ScyllaDB node assigns a connection to its shard-aware port to the shard
// equal to the connection's source port modulo the node's number of shards.
// Source ports are chosen from the upper half of the port range, which
// operating systems do not reserve for well-known services.
const (
	minSourcePort = 1 << 15
	maxSourcePort = 1<<16 - 1
)

// unreachableCooldown is how long a Dialer connects to a node's regular port
// after its shard-aware port could not be reached.
const unreachableCooldown = 5 * time.Minute

// defaultHandshakeTimeout limits TLS handshakes, like the driver's default
// ClusterConfig.ConnectTimeout.
const defaultHandshakeTimeout = 11 * time.Second

// maxAddrNotAvailable is how many source ports of one dial may fail with
// EADDRNOTAVAIL before the Dialer stops trying others. A port fails this way
// when its connection to the node would duplicate one that exists, and every
// port fails this way when the configured local address is not available.
const maxAddrNotAvailable = 16

// Dialer is a gocql.HostDialer that connects to the shard the pool asks for,
// through the shard-aware port a ScyllaDB node advertises. It falls back to
// the node's regular port when the node advertises no shard-aware port, when
// the shard-aware port cannot be reached, or when every source port that
// selects the shard is in use.
//
// The zero value is not usable; use NewDialer.
type Dialer struct {
	dialer           net.Dialer
	tlsConfig        *tls.Config
	handshakeTimeout time.Duration
	logger           gocql.StructuredLogger

	// unreachable maps shard-aware addresses that could not be reached to
	// the time until which they are not dialed.
	unreachable sync.Map
	now         func() time.Time
}

var _ gocql.TargetedHostDialer = (*Dialer)(nil)

// DialerOption configures a Dialer.
type DialerOption func(*Dialer)

// WithNetDialer sets the net.Dialer used to connect, for its timeout,
// keep-alive and local address settings. The port of its LocalAddr is
// overridden to select shards; the IP address is kept.
func WithNetDialer(d *net.Dialer) DialerOption {
	return func(sd *Dialer) { sd.dialer = *d }
}

// WithHandshakeTimeout limits each TLS handshake to timeout; zero means no
// limit. The default is 11 seconds.
func WithHandshakeTimeout(timeout time.Duration) DialerOption {
	return func(sd *Dialer) { sd.handshakeTimeout = timeout }
}

// WithTLSConfig makes the Dialer establish TLS sessions with config, through
// the node's TLS shard-aware port. A config without a ServerName verifies the
// host name the driver knows the node by.
func WithTLSConfig(config *tls.Config) DialerOption {
	return func(sd *Dialer) { sd.tlsConfig = config }
}

// WithLogger sets the logger the Dialer reports falling back to the regular
// port to.
func WithLogger(logger gocql.StructuredLogger) DialerOption {
	return func(sd *Dialer) { sd.logger = logger }
}

// NewDialer returns a Dialer configured by opts.
func NewDialer(opts ...DialerOption) *Dialer {
	d := &Dialer{logger: nopLogger{}, now: time.Now, handshakeTimeout: defaultHandshakeTimeout}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// DialHost connects to the node's regular port.
func (d *Dialer) DialHost(ctx context.Context, host *gocql.HostInfo) (*gocql.DialedHost, error) {
	conn, err := d.dialer.DialContext(ctx, "tcp", host.ConnectAddressAndPort())
	if err != nil {
		return nil, err
	}
	return d.wrapTLS(ctx, conn, host)
}

// wrapTLS establishes a TLS session on conn if the Dialer uses TLS, and closes
// conn if that fails.
func (d *Dialer) wrapTLS(ctx context.Context, conn net.Conn, host *gocql.HostInfo) (*gocql.DialedHost, error) {
	if d.tlsConfig != nil && d.handshakeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.handshakeTimeout)
		defer cancel()
	}
	return gocql.WrapTLS(ctx, conn, host.HostnameAndPort(), d.tlsConfig)
}

// DialHostTarget connects to target.Slot, the shard the pool is missing a
// connection to, through the node's shard-aware port.
func (d *Dialer) DialHostTarget(ctx context.Context, host *gocql.HostInfo, target gocql.DialTarget) (*gocql.DialedHost, error) {
	portKey := keyShardAwarePort
	if d.tlsConfig != nil {
		portKey = keyShardAwarePortTLS
	}
	port, err := strconv.ParseUint(option(target.Supported, portKey), 10, 16)
	if err != nil || port == 0 || target.Slots < 1 || target.Slot < 0 || target.Slot >= target.Slots {
		return d.DialHost(ctx, host)
	}

	ip, translatedPort := host.ConnectAddressForPort(int(port))
	if ip == nil || ip.IsUnspecified() || translatedPort <= 0 {
		return d.DialHost(ctx, host)
	}
	addr := net.JoinHostPort(ip.String(), strconv.Itoa(translatedPort))
	if until, ok := d.unreachable.Load(addr); ok && d.now().Before(until.(time.Time)) {
		return d.DialHost(ctx, host)
	}

	conn, err := d.dialShard(ctx, addr, target.Slot, target.Slots)
	if err != nil {
		return d.fallBack(ctx, host, addr, err)
	}
	dialed, err := d.wrapTLS(ctx, conn, host)
	if err != nil {
		return d.fallBack(ctx, host, addr, fmt.Errorf("shardaware: TLS handshake with the shard-aware port failed: %w", err))
	}
	dialed.Targeted = true
	return dialed, nil
}

// fallBack connects to the node's regular port after connecting to its
// shard-aware port at addr failed with shardErr.
func (d *Dialer) fallBack(ctx context.Context, host *gocql.HostInfo, addr string, shardErr error) (*gocql.DialedHost, error) {
	if ctx.Err() != nil {
		return nil, shardErr
	}
	dialed, err := d.DialHost(ctx, host)
	if err == nil && !errors.Is(shardErr, errSourcePortsInUse) {
		// The node is up, so its shard-aware port is blocked, not exposed or
		// not serving what it should, and would fail every targeted dial the
		// same way.
		d.unreachable.Store(addr, d.now().Add(unreachableCooldown))
		d.logger.Warning("Shard-aware port could not be used, connecting to the regular port. Connections land on random shards until the shard-aware port works.",
			gocql.NewLogFieldString("host_id", host.HostID()), gocql.NewLogFieldString("addr", addr),
			gocql.NewLogFieldString("cooldown", unreachableCooldown.String()), gocql.NewLogFieldError("err", shardErr))
	}
	return dialed, err
}

var errSourcePortsInUse = errors.New("shardaware: every source port that selects the shard is in use")

// dialShard connects to addr from the first available source port that
// selects shard out of shards, from the IP address of the net.Dialer's
// LocalAddr if it has one.
func (d *Dialer) dialShard(ctx context.Context, addr string, shard, shards int) (net.Conn, error) {
	var local net.TCPAddr
	if configured, ok := d.dialer.LocalAddr.(*net.TCPAddr); ok && configured != nil {
		local.IP, local.Zone = configured.IP, configured.Zone
	}
	notAvailable := 0
	first := minSourcePort + (shard-minSourcePort%shards+shards)%shards
	for port := first; port <= maxSourcePort; port += shards {
		dialer := d.dialer
		dialer.LocalAddr = &net.TCPAddr{IP: local.IP, Zone: local.Zone, Port: port}
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		switch {
		case errors.Is(err, syscall.EADDRINUSE):
			continue
		case errors.Is(err, syscall.EADDRNOTAVAIL):
			notAvailable++
			if notAvailable < maxAddrNotAvailable {
				continue
			}
		}
		return conn, err
	}
	return nil, errSourcePortsInUse
}

type nopLogger struct{}

func (nopLogger) Error(string, ...gocql.LogField)   {}
func (nopLogger) Warning(string, ...gocql.LogField) {}
func (nopLogger) Info(string, ...gocql.LogField)    {}
func (nopLogger) Debug(string, ...gocql.LogField)   {}
