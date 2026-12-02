package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/sagernet/sing-box/adapter"
	sbOutbound "github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// PathProbeResult holds per-hop segment latencies and the trace response from the exit hop.
type PathProbeResult struct {
	HopLatencies []time.Duration
	TotalLatency time.Duration
	Body         []byte
}

// ProbePath builds an isolated chain for nodes, executes an HTTP GET to url,
// and measures the network RTT added by each hop segment.
func (m *OutboundManager) ProbePath(ctx context.Context, nodes []*node.NodeEntry, url string) (*PathProbeResult, error) {
	if m == nil || len(nodes) == 0 {
		return nil, ErrOutboundNotReady
	}
	if len(nodes) == 1 && nodes[0].RoutingRole() == node.RoleChain {
		m.EnsureNodeOutbound(nodes[0].Hash)
		ptr := nodes[0].Outbound.Load()
		if ptr == nil {
			return nil, ErrOutboundNotReady
		}
		res, err := netutil.HTTPGetViaOutbound(ctx, *ptr, url, netutil.OutboundHTTPOptions{RequireStatusOK: true})
		if err != nil {
			return nil, err
		}
		return &PathProbeResult{
			HopLatencies: []time.Duration{res.Latency},
			TotalLatency: res.Latency,
			Body:         res.Body,
		}, nil
	}

	if !m.beginBuild() {
		return nil, ErrOutboundNotReady
	}
	owned, states, last, err := buildProbePath(m.builder, nodes)
	m.endBuild()
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, ob := range slices.Backward(owned) {
			closeOutbound(ob)
		}
	}()

	res, err := netutil.HTTPGetViaOutbound(ctx, last, url, netutil.OutboundHTTPOptions{RequireStatusOK: true})
	if err != nil {
		return nil, err
	}

	hops := make([]time.Duration, len(states))
	var prevCum time.Duration
	for i := range states {
		cum := time.Duration(states[i].cumRTT.Load())
		if cum <= 0 && i == len(states)-1 {
			cum = res.Latency
		}
		if cum > prevCum {
			hops[i] = cum - prevCum
			prevCum = cum
		}
	}
	total := res.Latency
	if total <= 0 {
		total = prevCum
	}
	return &PathProbeResult{
		HopLatencies: hops,
		TotalLatency: total,
		Body:         res.Body,
	}, nil
}

func buildProbePath(builder OutboundBuilder, nodes []*node.NodeEntry) ([]adapter.Outbound, []hopProbeState, adapter.Outbound, error) {
	withDetour, canDetour := builder.(detourBuilder)
	if !canDetour && len(nodes) > 1 {
		return nil, nil, nil, errors.New("builder does not support chain proxy")
	}

	states := make([]hopProbeState, len(nodes))
	owned := make([]adapter.Outbound, 0, len(nodes))
	closeOwned := func() {
		for _, ob := range slices.Backward(owned) {
			closeOutbound(ob)
		}
	}

	var prev adapter.Outbound
	var prevNetworks []string
	if canDetour {
		prev = &directProbeOutbound{
			Adapter: newChainAdapter(),
			builder: builder,
			state:   &states[0],
		}
	}

	var last adapter.Outbound
	for i, entry := range nodes {
		if i > 0 {
			need := requiredUpstreamNetwork(entry.RawOptions)
			if !slices.Contains(prevNetworks, need) {
				closeOwned()
				return nil, nil, nil, fmt.Errorf("hop %d cannot forward %s required by hop %d", i, need, i+1)
			}
		}

		var built adapter.Outbound
		var err error
		if prev != nil {
			built, err = buildOutboundSafely(builderFunc(func(raw json.RawMessage) (adapter.Outbound, error) {
				return withDetour.BuildWithDetour(raw, prev)
			}), entry.RawOptions)
			if err != nil && i == 0 {
				built, err = buildOutboundSafely(builder, entry.RawOptions)
			}
		} else {
			built, err = buildOutboundSafely(builder, entry.RawOptions)
		}
		if err != nil {
			closeOwned()
			return nil, nil, nil, fmt.Errorf("hop %d: %w", i+1, err)
		}
		owned = append(owned, built)
		last = built

		if i+1 < len(nodes) {
			networks := relayNetworks(entry.RawOptions, built)
			if len(networks) == 0 {
				closeOwned()
				return nil, nil, nil, fmt.Errorf("hop %d cannot forward traffic", i+1)
			}
			prevNetworks = networks
			prev = &hopProbeOutbound{
				Outbound: built,
				networks: networks,
				hopIndex: i + 1,
				prev:     &states[i],
				state:    &states[i+1],
			}
		}
	}
	return owned, states, last, nil
}

type hopProbeState struct {
	cumRTT  atomic.Int64
	readyNs atomic.Int64
}

func (s *hopProbeState) recordRTT(rttNs int64, ready time.Time) {
	if rttNs <= 0 {
		rttNs = 1
	}
	s.cumRTT.CompareAndSwap(0, rttNs)
	s.markReady(ready)
}

func (s *hopProbeState) markReady(t time.Time) {
	ns := t.UnixNano()
	for {
		cur := s.readyNs.Load()
		if ns <= cur || s.readyNs.CompareAndSwap(cur, ns) {
			return
		}
	}
}

type directProbeOutbound struct {
	sbOutbound.Adapter
	builder OutboundBuilder
	state   *hopProbeState
}

func (d *directProbeOutbound) resolveAddr(ctx context.Context, destination M.Socksaddr) (M.Socksaddr, error) {
	if !destination.IsFqdn() {
		return destination, nil
	}
	if sb, ok := d.builder.(*SingboxBuilder); ok && sb.dnsRouter != nil {
		addrs, err := sb.dnsRouter.Lookup(ctx, destination.Fqdn, adapter.DNSQueryOptions{})
		if err != nil {
			return M.Socksaddr{}, err
		}
		if len(addrs) == 0 {
			return M.Socksaddr{}, fmt.Errorf("lookup %s: no addresses", destination.Fqdn)
		}
		return M.SocksaddrFrom(addrs[0], destination.Port), nil
	}
	addrs, err := net.DefaultResolver.LookupNetIP(ctx, "ip", destination.Fqdn)
	if err != nil {
		return M.Socksaddr{}, err
	}
	if len(addrs) == 0 {
		return M.Socksaddr{}, fmt.Errorf("lookup %s: no addresses", destination.Fqdn)
	}
	return M.SocksaddrFrom(addrs[0], destination.Port), nil
}

func (d *directProbeOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	addr, err := d.resolveAddr(ctx, destination)
	if err != nil {
		return nil, fmt.Errorf("hop 1: %w", err)
	}
	start := time.Now()
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr.String())
	if err != nil {
		return nil, fmt.Errorf("hop 1: %w", err)
	}
	if N.NetworkName(network) == N.NetworkUDP {
		return &probeConn{Conn: conn, state: d.state, measureIO: true}, nil
	}
	done := time.Now()
	d.state.recordRTT(done.Sub(start).Nanoseconds(), done)
	return &probeConn{Conn: conn, state: d.state}, nil
}

func (d *directProbeOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	var target *net.UDPAddr
	if destination.IsValid() {
		addr, err := d.resolveAddr(ctx, destination)
		if err != nil {
			return nil, fmt.Errorf("hop 1: %w", err)
		}
		target = addr.UDPAddr()
	}
	pc, err := (&net.ListenConfig{}).ListenPacket(ctx, "udp", "")
	if err != nil {
		return nil, fmt.Errorf("hop 1: %w", err)
	}
	return &probePacketConn{PacketConn: pc, state: d.state, resolve: d.resolveAddr, fallbackTarget: target}, nil
}

type hopProbeOutbound struct {
	adapter.Outbound
	networks []string
	hopIndex int
	prev     *hopProbeState
	state    *hopProbeState
}

func (h *hopProbeOutbound) Network() []string { return h.networks }

func (h *hopProbeOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if !slices.Contains(h.networks, N.NetworkName(network)) {
		return nil, routing.ErrNoAvailableRelay
	}
	start := time.Now()
	conn, err := h.Outbound.DialContext(ctx, network, destination)
	if err != nil {
		return nil, fmt.Errorf("hop %d -> hop %d: %w", h.hopIndex, h.hopIndex+1, err)
	}
	done := time.Now()
	early, ok := common.Cast[N.EarlyConn](conn)
	if (ok && early.NeedHandshake()) || N.NetworkName(network) == N.NetworkUDP {
		return &probeConn{Conn: conn, state: h.state, measureIO: true}, nil
	}
	baseNs := start.UnixNano()
	if prevReady := h.prev.readyNs.Load(); prevReady > baseNs && prevReady < done.UnixNano() {
		baseNs = prevReady
	}
	h.state.recordRTT(done.UnixNano()-baseNs, done)
	return &probeConn{Conn: conn, state: h.state}, nil
}

func (h *hopProbeOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if !slices.Contains(h.networks, N.NetworkUDP) {
		return nil, routing.ErrNoAvailableRelay
	}
	pc, err := h.Outbound.ListenPacket(ctx, destination)
	if err != nil {
		return nil, fmt.Errorf("hop %d -> hop %d: %w", h.hopIndex, h.hopIndex+1, err)
	}
	return &probePacketConn{PacketConn: pc, state: h.state}, nil
}

type probeConn struct {
	net.Conn
	state     *hopProbeState
	measureIO bool
	writeNs   atomic.Int64
	doneIO    atomic.Bool
}

func (c *probeConn) Write(p []byte) (int, error) {
	if c.measureIO && len(p) > 0 {
		c.writeNs.CompareAndSwap(0, time.Now().UnixNano())
	}
	return c.Conn.Write(p)
}

func (c *probeConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		now := time.Now()
		if c.measureIO && c.doneIO.CompareAndSwap(false, true) {
			if start := c.writeNs.Load(); start > 0 {
				c.state.recordRTT(now.UnixNano()-start, now)
				return n, err
			}
		}
		c.state.markReady(now)
	}
	return n, err
}

type probePacketConn struct {
	net.PacketConn
	state          *hopProbeState
	resolve        func(context.Context, M.Socksaddr) (M.Socksaddr, error)
	fallbackTarget *net.UDPAddr
	writeNs        atomic.Int64
	doneIO         atomic.Bool
}

func (c *probePacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if c.resolve != nil {
		if _, ok := addr.(*net.UDPAddr); !ok {
			if sa := M.SocksaddrFromNet(addr); sa.IsValid() {
				if resolved, err := c.resolve(context.Background(), sa); err == nil {
					addr = resolved.UDPAddr()
				}
			} else if c.fallbackTarget != nil {
				addr = c.fallbackTarget
			}
		}
	}
	if len(p) > 0 {
		c.writeNs.CompareAndSwap(0, time.Now().UnixNano())
	}
	return c.PacketConn.WriteTo(p, addr)
}

func (c *probePacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(p)
	if n > 0 {
		now := time.Now()
		if c.doneIO.CompareAndSwap(false, true) {
			if start := c.writeNs.Load(); start > 0 {
				c.state.recordRTT(now.UnixNano()-start, now)
				return n, addr, err
			}
		}
		c.state.markReady(now)
	}
	return n, addr, err
}
