package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync/atomic"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// Path versions share the transport pool's monotonic version check with node outbounds.
var nextPathVersion atomic.Uint64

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

func buildFixedPath(pool OutboundPool, builder OutboundBuilder, hash node.Hash, nodes []*node.NodeEntry) (*fixedPath, error) {
	if len(nodes) == 0 {
		return nil, ErrOutboundNotReady
	}
	withDetour, ok := builder.(detourBuilder)
	if !ok && len(nodes) > 1 {
		return nil, errors.New("builder does not support chain proxy")
	}
	p := &fixedPath{pool: pool, hash: hash, version: nextPathVersion.Add(1), nodes: nodes}
	var prev *hopRelayOutbound
	for i, entry := range nodes {
		if i > 0 {
			need := requiredUpstreamNetwork(entry.RawOptions)
			if !slices.Contains(prev.networks, need) {
				_ = p.Close()
				return nil, fmt.Errorf("hop %d cannot forward %s required by hop %d", i, need, i+1)
			}
		}
		var ob adapter.Outbound
		if i == 0 && entry.RoutingRole() != node.RoleChain {
			if ptr := entry.Outbound.Load(); ptr != nil {
				if ready, ok := (*ptr).(interface{ Ready() bool }); !ok || ready.Ready() {
					ob = *ptr
					p.first = ptr
				}
			}
		}
		if ob == nil {
			hopBuilder := builder
			if prev != nil {
				hopBuilder = builderFunc(func(raw json.RawMessage) (adapter.Outbound, error) {
					return withDetour.BuildWithDetour(raw, prev)
				})
			}
			built, err := buildOutboundSafely(hopBuilder, entry.RawOptions)
			if err != nil {
				_ = p.Close()
				return nil, fmt.Errorf("hop %d: %w", i+1, err)
			}
			ob = built
			p.owned = append(p.owned, built)
		}
		p.Outbound = ob
		if i+1 < len(nodes) {
			var networks []string
			if capable, ok := ob.(interface{ RelayNetworks() []string }); ok {
				networks = capable.RelayNetworks()
			} else {
				networks = relayNetworks(entry.RawOptions, ob)
			}
			if len(networks) == 0 {
				_ = p.Close()
				return nil, fmt.Errorf("hop %d cannot forward traffic", i+1)
			}
			prev = &hopRelayOutbound{Outbound: ob, networks: networks}
		}
	}
	return p, nil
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

func (m *OutboundManager) ResolvePath(nodes []*node.NodeEntry) (adapter.Outbound, error) {
	hash := pathNodesHash(nodes)
	m.pathMu.Lock()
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
	if m.isClosed() || (m.isPathActive != nil && !m.isPathActive(hash)) {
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

// PrunePaths closes cached paths that are no longer referenced by active manual leases.
func (m *OutboundManager) PrunePaths() {
	m.prunePathsWhere(func(hash node.Hash, _ *fixedPath) bool {
		return m.isPathActive == nil || !m.isPathActive(hash)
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
