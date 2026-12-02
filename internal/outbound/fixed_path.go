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
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// Path versions share the transport pool's monotonic version check with node outbounds.
var nextPathVersion atomic.Uint64

// PathProbeResult holds per-hop segment latencies and the trace response from the exit hop.
type PathProbeResult struct {
	HopLatencies []time.Duration
	TotalLatency time.Duration
	Body         []byte
}

// fixedPath chains a sequence of hops, reusing the first hop's pooled outbound
// when it is not itself a dynamic subscription chain.
type fixedPath struct {
	adapter.Outbound
	pool    OutboundPool
	hash    node.Hash
	version uint64
	nodes   []*node.NodeEntry
	first   *adapter.Outbound
	owned   []adapter.Outbound
}

func (p *fixedPath) RoutingVersion() uint64   { return p.version }
func (p *fixedPath) ChainProxy() bool         { return len(p.nodes) > 1 }
func (p *fixedPath) TransportHash() node.Hash { return p.hash }

func (p *fixedPath) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	conn, err := p.Outbound.DialContext(ctx, network, destination)
	if err != nil || len(p.nodes) < 2 || N.NetworkName(network) != N.NetworkTCP {
		return conn, err
	}
	relay := p.nodes[len(p.nodes)-2].Hash
	var tag string
	if p.pool != nil {
		tag = p.pool.ResolveNodeDisplayTag(relay)
	}
	return &relayConn{Conn: conn, info: node.RelayInfo{Hash: relay, Tag: tag}}, nil
}

func (p *fixedPath) Close() error {
	for _, ob := range slices.Backward(p.owned) {
		closeOutbound(ob)
	}
	return nil
}

func (p *fixedPath) matches(nodes []*node.NodeEntry) bool {
	if p == nil || !slices.Equal(p.nodes, nodes) {
		return false
	}
	if p.first != nil {
		if nodes[0].Outbound.Load() != p.first {
			return false
		}
		if ready, ok := (*p.first).(interface{ Ready() bool }); ok && !ready.Ready() {
			return false
		}
	}
	return true
}

// hopRelayOutbound limits a hop to the networks it can forward, like relayOutbound does for chains.
type hopRelayOutbound struct {
	adapter.Outbound
	networks []string
}

func (h *hopRelayOutbound) Network() []string { return h.networks }

func (h *hopRelayOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if !slices.Contains(h.networks, N.NetworkName(network)) {
		return nil, routing.ErrNoAvailableRelay
	}
	return h.Outbound.DialContext(ctx, network, destination)
}

func (h *hopRelayOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if !slices.Contains(h.networks, N.NetworkUDP) {
		return nil, routing.ErrNoAvailableRelay
	}
	return h.Outbound.ListenPacket(ctx, destination)
}

func requiredUpstreamNetwork(raw json.RawMessage) string {
	var opts struct {
		Type      string `json:"type"`
		Transport struct {
			Type string `json:"type"`
		} `json:"transport"`
	}
	if json.Unmarshal(raw, &opts) != nil {
		return N.NetworkTCP
	}
	switch opts.Type {
	case "hysteria", "hysteria2", "tuic", "wireguard":
		return N.NetworkUDP
	}
	if opts.Transport.Type == "quic" {
		return N.NetworkUDP
	}
	return N.NetworkTCP
}

type hopBuildFunc func(index int, entry *node.NodeEntry, prev adapter.Outbound) (ob adapter.Outbound, owned bool, err error)
type hopWrapFunc func(index int, ob adapter.Outbound, networks []string) adapter.Outbound

func buildHopChain(nodes []*node.NodeEntry, buildHop hopBuildFunc, wrapRelay hopWrapFunc) (adapter.Outbound, []adapter.Outbound, error) {
	if len(nodes) == 0 {
		return nil, nil, ErrOutboundNotReady
	}
	owned := make([]adapter.Outbound, 0, len(nodes))
	closeOwned := func() {
		for _, ob := range slices.Backward(owned) {
			closeOutbound(ob)
		}
	}
	var prev adapter.Outbound
	var prevNetworks []string
	var last adapter.Outbound
	for i, entry := range nodes {
		if i > 0 {
			need := requiredUpstreamNetwork(entry.RawOptions)
			if !slices.Contains(prevNetworks, need) {
				closeOwned()
				return nil, nil, fmt.Errorf("hop %d cannot forward %s required by hop %d", i, need, i+1)
			}
		}
		ob, isOwned, err := buildHop(i, entry, prev)
		if err != nil {
			closeOwned()
			return nil, nil, fmt.Errorf("hop %d: %w", i+1, err)
		}
		if isOwned {
			owned = append(owned, ob)
		}
		last = ob
		if i+1 < len(nodes) {
			networks := relayNetworks(entry.RawOptions, ob)
			if len(networks) == 0 {
				closeOwned()
				return nil, nil, fmt.Errorf("hop %d cannot forward traffic", i+1)
			}
			prevNetworks = networks
			prev = wrapRelay(i, ob, networks)
		}
	}
	return last, owned, nil
}

func buildFixedPath(pool OutboundPool, builder OutboundBuilder, hash node.Hash, nodes []*node.NodeEntry) (*fixedPath, error) {
	withDetour, canDetour := builder.(detourBuilder)
	if !canDetour && len(nodes) > 1 {
		return nil, errors.New("builder does not support chain proxy")
	}
	p := &fixedPath{pool: pool, hash: hash, version: nextPathVersion.Add(1), nodes: nodes}
	last, owned, err := buildHopChain(
		nodes,
		func(i int, entry *node.NodeEntry, prev adapter.Outbound) (adapter.Outbound, bool, error) {
			if i == 0 && entry.RoutingRole() != node.RoleChain {
				if ptr := entry.Outbound.Load(); ptr != nil {
					if ready, ok := (*ptr).(interface{ Ready() bool }); !ok || ready.Ready() {
						p.first = ptr
						return *ptr, false, nil
					}
				}
			}
			hopBuilder := builder
			if prev != nil {
				hopBuilder = builderFunc(func(raw json.RawMessage) (adapter.Outbound, error) {
					return withDetour.BuildWithDetour(raw, prev)
				})
			}
			built, err := buildOutboundSafely(hopBuilder, entry.RawOptions)
			return built, err == nil, err
		},
		func(_ int, ob adapter.Outbound, networks []string) adapter.Outbound {
			return &hopRelayOutbound{Outbound: ob, networks: networks}
		},
	)
	if err != nil {
		return nil, err
	}
	p.Outbound = last
	p.owned = owned
	return p, nil
}

// ProbePath builds an isolated chain for nodes, executes an HTTP GET to url,
// and measures the network RTT added by each hop segment.
func (m *OutboundManager) ProbePath(ctx context.Context, nodes []*node.NodeEntry, url string) (*PathProbeResult, error) {
	if m == nil || len(nodes) == 0 {
		return nil, ErrOutboundNotReady
	}
	withDetour, canDetour := m.builder.(detourBuilder)
	if !canDetour && len(nodes) > 1 {
		return nil, errors.New("builder does not support chain proxy")
	}
	if !m.beginBuild() {
		return nil, ErrOutboundNotReady
	}
	states := make([]hopProbeState, len(nodes))
	last, owned, err := buildHopChain(
		nodes,
		func(i int, entry *node.NodeEntry, prev adapter.Outbound) (adapter.Outbound, bool, error) {
			hopBuilder := m.builder
			if prev != nil {
				hopBuilder = builderFunc(func(raw json.RawMessage) (adapter.Outbound, error) {
					return withDetour.BuildWithDetour(raw, prev)
				})
			} else if i == 0 {
				if sb, ok := m.builder.(*SingboxBuilder); ok {
					hopBuilder = builderFunc(func(raw json.RawMessage) (adapter.Outbound, error) {
						return sb.buildWithDirectWrapper(raw, func(base N.Dialer) adapter.Outbound {
							return &hopProbeOutbound{
								Outbound: &serverDialer{Adapter: newChainAdapter(), Dialer: base},
								networks: []string{N.NetworkTCP, N.NetworkUDP},
								state:    &states[0],
							}
						})
					})
				}
			}
			built, err := buildOutboundSafely(hopBuilder, entry.RawOptions)
			return built, err == nil, err
		},
		func(i int, ob adapter.Outbound, networks []string) adapter.Outbound {
			return &hopProbeOutbound{
				Outbound: ob,
				networks: networks,
				hopIndex: i + 1,
				prev:     &states[i],
				state:    &states[i+1],
			}
		},
	)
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

func pathNodesHash(nodes []*node.NodeEntry) node.Hash {
	hops := make([]node.Hash, len(nodes))
	for i, entry := range nodes {
		hops[i] = entry.Hash
	}
	return node.PathHash(hops)
}

// PreparePath validates and builds a multi-hop/private path before saving a manual assignment.
// Callers invoke finish(true) after publishing the assignment, or finish(false) on abort.
func (m *OutboundManager) PreparePath(nodes []*node.NodeEntry) (func(commit bool), error) {
	noop := func(bool) {}
	if len(nodes) == 1 && nodes[0].RoutingRole() != node.RoleChain {
		if !nodes[0].HasOutbound() {
			m.EnsureNodeOutbound(nodes[0].Hash)
			if !nodes[0].HasOutbound() {
				if msg := nodes[0].GetLastError(); msg != "" {
					return nil, errors.New(msg)
				}
				return nil, ErrOutboundNotReady
			}
		}
		return noop, nil
	}
	hash := pathNodesHash(nodes)
	m.pathMu.Lock()
	hit := m.paths[hash].matches(nodes)
	m.pathMu.Unlock()
	if hit {
		return noop, nil
	}
	if !m.beginBuild() {
		return nil, ErrOutboundNotReady
	}
	built, err := buildFixedPath(m.pool, m.builder, hash, nodes)
	m.endBuild()
	if err != nil {
		return nil, err
	}
	return func(commit bool) {
		if !commit {
			_ = built.Close()
			return
		}
		_, _ = m.publishPath(hash, nodes, built)
	}, nil
}

// AdjustPathRef updates the active manual lease reference count for pathHash.
// When immediate is true and the count reaches zero, any cached path is closed right away.
func (m *OutboundManager) AdjustPathRef(pathHash node.Hash, delta int, immediate bool) {
	if m == nil || pathHash.IsZero() || delta == 0 {
		return
	}
	var evicted *fixedPath
	m.pathMu.Lock()
	next := m.refs[pathHash] + delta
	if next > 0 {
		m.refs[pathHash] = next
	} else {
		delete(m.refs, pathHash)
		if immediate {
			evicted = m.evictPathLocked(pathHash)
		}
	}
	m.pathMu.Unlock()
	if evicted != nil {
		_ = evicted.Close()
	}
}

// ResolveHops resolves an ordered list of node hashes into its cached or newly built path outbound.
func (m *OutboundManager) ResolveHops(hops []node.Hash) (adapter.Outbound, error) {
	if m == nil || len(hops) == 0 {
		return nil, ErrOutboundNotReady
	}
	nodes := make([]*node.NodeEntry, len(hops))
	for i, h := range hops {
		entry, ok := m.pool.GetEntry(h)
		if !ok {
			return nil, ErrOutboundNotReady
		}
		nodes[i] = entry
	}
	return m.ResolvePath(nodes)
}

func (m *OutboundManager) ResolvePath(nodes []*node.NodeEntry) (adapter.Outbound, error) {
	hash := pathNodesHash(nodes)
	m.pathMu.Lock()
	if m.refs[hash] <= 0 {
		m.pathMu.Unlock()
		return nil, ErrOutboundNotReady
	}
	if p := m.paths[hash]; p.matches(nodes) {
		m.pathMu.Unlock()
		return p, nil
	}
	m.pathMu.Unlock()

	if !m.beginBuild() {
		return nil, ErrOutboundNotReady
	}
	defer m.endBuild()

	built, err := buildFixedPath(m.pool, m.builder, hash, nodes)
	if err != nil {
		return nil, err
	}
	return m.publishPath(hash, nodes, built)
}

func (m *OutboundManager) publishPath(hash node.Hash, nodes []*node.NodeEntry, built *fixedPath) (adapter.Outbound, error) {
	m.pathMu.Lock()
	if m.isClosed() || m.refs[hash] <= 0 {
		m.pathMu.Unlock()
		_ = built.Close()
		return nil, ErrOutboundNotReady
	}
	for _, entry := range nodes {
		if !m.isLiveEntry(entry.Hash, entry) {
			m.pathMu.Unlock()
			_ = built.Close()
			return nil, ErrOutboundNotReady
		}
	}
	if p := m.paths[hash]; p.matches(nodes) {
		m.pathMu.Unlock()
		_ = built.Close()
		return p, nil
	}
	evicted := m.evictPathLocked(hash)
	m.paths[hash] = built
	m.pathMu.Unlock()
	if evicted != nil {
		_ = evicted.Close()
	}
	return built, nil
}

// PrunePaths closes cached paths whose reference count has reached zero.
func (m *OutboundManager) PrunePaths() {
	m.prunePathsWhere(func(hash node.Hash, _ *fixedPath) bool {
		return m.refs[hash] <= 0
	})
}

func (m *OutboundManager) clearPaths() {
	m.prunePathsWhere(func(node.Hash, *fixedPath) bool { return true })
}

func (m *OutboundManager) evictNodePaths(entry *node.NodeEntry) {
	m.prunePathsWhere(func(_ node.Hash, built *fixedPath) bool {
		return built != nil && slices.Contains(built.nodes, entry)
	})
}

func (m *OutboundManager) prunePathsWhere(shouldEvict func(node.Hash, *fixedPath) bool) {
	if m == nil {
		return
	}
	var evicted []*fixedPath
	m.pathMu.Lock()
	for hash, built := range m.paths {
		if shouldEvict(hash, built) {
			if old := m.evictPathLocked(hash); old != nil {
				evicted = append(evicted, old)
			}
		}
	}
	m.pathMu.Unlock()
	for _, old := range evicted {
		_ = old.Close()
	}
}

// Called with pathMu held so transport eviction precedes publication of the next path version.
func (m *OutboundManager) evictPathLocked(hash node.Hash) *fixedPath {
	built, ok := m.paths[hash]
	if !ok {
		return nil
	}
	delete(m.paths, hash)
	if m.onPathEvicted != nil {
		m.onPathEvicted(hash)
	}
	return built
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

type hopProbeOutbound struct {
	adapter.Outbound
	networks []string
	hopIndex int
	prev     *hopProbeState
	state    *hopProbeState
}

func (h *hopProbeOutbound) Network() []string { return h.networks }

func (h *hopProbeOutbound) wrapErr(err error) error {
	if h.hopIndex == 0 {
		return fmt.Errorf("hop 1: %w", err)
	}
	return fmt.Errorf("hop %d -> hop %d: %w", h.hopIndex, h.hopIndex+1, err)
}

func (h *hopProbeOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if !slices.Contains(h.networks, N.NetworkName(network)) {
		return nil, routing.ErrNoAvailableRelay
	}
	start := time.Now()
	conn, err := h.Outbound.DialContext(ctx, network, destination)
	if err != nil {
		return nil, h.wrapErr(err)
	}
	done := time.Now()
	early, ok := common.Cast[N.EarlyConn](conn)
	if (ok && early.NeedHandshake()) || N.NetworkName(network) == N.NetworkUDP {
		return &probeConn{Conn: conn, state: h.state, measureIO: true}, nil
	}
	baseNs := start.UnixNano()
	if h.prev != nil {
		if prevReady := h.prev.readyNs.Load(); prevReady > baseNs && prevReady < done.UnixNano() {
			baseNs = prevReady
		}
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
		return nil, h.wrapErr(err)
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
	state   *hopProbeState
	writeNs atomic.Int64
	doneIO  atomic.Bool
}

func (c *probePacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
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
