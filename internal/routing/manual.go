package routing

import (
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/puzpuzpuz/xsync/v4"
)

var ErrAssignmentRequired = errors.New("manual node assignment required")

// ManualAccount tracks the full lifecycle of an account on a manual platform:
// unassigned (len(Hops) == 0), active, or expired (len(Hops) > 0 && !Active).
type ManualAccount struct {
	Hops           []node.Hash
	EgressIP       netip.Addr
	CreatedAtNs    int64
	ExpiryNs       int64
	LastAccessedNs int64
}

func (m ManualAccount) Active(nowNs int64) bool {
	return len(m.Hops) > 0 && m.CreatedAtNs > 0 && !model.LeaseExpired(m.ExpiryNs, nowNs)
}

func (m ManualAccount) idleSinceNs() int64 {
	return max(m.LastAccessedNs, m.ExpiryNs)
}

func ParseManualHops(raw []string) ([]node.Hash, error) {
	if len(raw) == 0 {
		return nil, errors.New("at least one hop is required")
	}
	hops := make([]node.Hash, len(raw))
	seen := make(map[node.Hash]bool, len(raw))
	for i, value := range raw {
		h, err := node.ParseHex(value)
		if err != nil || h.IsZero() || seen[h] {
			return nil, fmt.Errorf("hop %d: invalid or repeated node hash", i+1)
		}
		hops[i], seen[h] = h, true
	}
	return hops, nil
}

func (r *Router) IsManualPlatform(name string) bool {
	if r == nil {
		return false
	}
	p, err := r.resolvePlatform(name)
	return err == nil && p.AllocationPolicy == platform.AllocationPolicyManual
}

func (r *Router) ManualNodes(p *platform.Platform, hops []node.Hash) ([]*node.NodeEntry, error) {
	nodes := make([]*node.NodeEntry, len(hops))
	for i, h := range hops {
		entry, ok := r.pool.GetEntry(h)
		if !ok || !entry.IsHealthy() || !p.View().Contains(h) {
			return nil, fmt.Errorf("hop %d: %w", i+1, ErrNoAvailableNodes)
		}
		nodes[i] = entry
	}
	return nodes, nil
}

func (r *Router) routeManual(p *platform.Platform, state *PlatformRoutingState, account string) (RouteResult, error) {
	if strings.TrimSpace(account) == "" {
		return RouteResult{}, ErrAssignmentRequired
	}
	nowNs := time.Now().UnixNano()

	var (
		nodes    []*node.NodeEntry
		exit     *node.NodeEntry
		ip       netip.Addr
		expired  *LeaseEvent
		touched  *LeaseEvent
		routeErr error
	)
	state.Manual.Compute(account, func(cur ManualAccount, loaded bool) (ManualAccount, xsync.ComputeOp) {
		if curPlat, ok := r.pool.GetPlatform(p.ID); !ok || curPlat.AllocationPolicy != platform.AllocationPolicyManual {
			routeErr = ErrNoAvailableNodes
			return cur, xsync.CancelOp
		}
		if !loaded || !cur.Active(nowNs) {
			if loaded && cur.CreatedAtNs > 0 {
				oldExit := cur.Hops[len(cur.Hops)-1]
				state.IPLoadStats.Dec(cur.EgressIP)
				expired = &LeaseEvent{
					Type:        LeaseExpire,
					PlatformID:  p.ID,
					Account:     account,
					NodeHash:    oldExit,
					EgressIP:    cur.EgressIP,
					CreatedAtNs: cur.CreatedAtNs,
					Manual:      true,
				}
				cur.EgressIP = netip.Addr{}
				cur.CreatedAtNs = 0
			}
			cur.LastAccessedNs = nowNs
			routeErr = ErrAssignmentRequired
			return cur, xsync.UpdateOp
		}
		var err error
		nodes, err = r.ManualNodes(p, cur.Hops)
		if err != nil {
			routeErr = err
			return cur, xsync.CancelOp
		}
		exit = nodes[len(nodes)-1]
		ip = exit.GetEgressIP()
		if cur.EgressIP != ip {
			state.IPLoadStats.Dec(cur.EgressIP)
			state.IPLoadStats.Inc(ip)
			cur.EgressIP = ip
		}
		cur.LastAccessedNs = nowNs
		touched = &LeaseEvent{
			Type:       LeaseTouch,
			PlatformID: p.ID,
			Account:    account,
			NodeHash:   exit.Hash,
			EgressIP:   ip,
			Manual:     true,
		}
		return cur, xsync.UpdateOp
	})
	if expired != nil {
		r.manualPathsDirty.Store(true)
		r.emitLeaseEvent(*expired)
	}
	if routeErr != nil {
		return RouteResult{}, routeErr
	}
	if touched != nil {
		r.emitLeaseEvent(*touched)
	}

	res := RouteResult{
		NodeHash:    exit.Hash,
		NodeVersion: exit.RoutingVersion(),
		EgressIP:    ip,
	}
	if len(nodes) > 1 || exit.RoutingRole() == node.RoleChain {
		if r.resolvePath == nil {
			return RouteResult{}, ErrNoAvailableNodes
		}
		ob, err := r.resolvePath(nodes)
		if err != nil {
			return RouteResult{}, ErrNoAvailableNodes
		}
		res.Outbound = ob
		res.ChainProxy = len(nodes) > 1
		res.NodeVersion = 0
	}
	return res, nil
}

func (r *Router) StoreManualLease(platformID, account string, hops []node.Hash, createdAtNs, expiryNs int64) bool {
	state := r.ensurePlatformState(platformID)
	exit := hops[len(hops)-1]
	var ip netip.Addr
	if entry, ok := r.pool.GetEntry(exit); ok {
		ip = entry.GetEgressIP()
	}
	next := ManualAccount{
		Hops:           hops,
		EgressIP:       ip,
		CreatedAtNs:    createdAtNs,
		ExpiryNs:       expiryNs,
		LastAccessedNs: createdAtNs,
	}
	stored := false
	eventType := LeaseCreate
	state.Manual.Compute(account, func(cur ManualAccount, loaded bool) (ManualAccount, xsync.ComputeOp) {
		if p, ok := r.pool.GetPlatform(platformID); !ok || p.AllocationPolicy != platform.AllocationPolicyManual {
			return cur, xsync.CancelOp
		}
		stored = true
		if loaded && cur.CreatedAtNs > 0 {
			state.IPLoadStats.Dec(cur.EgressIP)
			eventType = LeaseReplace
		}
		state.IPLoadStats.Inc(ip)
		return next, xsync.UpdateOp
	})
	if !stored {
		return false
	}
	if eventType == LeaseReplace {
		r.manualPathsDirty.Store(true)
	}
	r.emitLeaseEvent(LeaseEvent{
		Type:        eventType,
		PlatformID:  platformID,
		Account:     account,
		NodeHash:    exit,
		EgressIP:    ip,
		CreatedAtNs: createdAtNs,
		Manual:      true,
	})
	return true
}

func (r *Router) GetManualAccount(platformID, account string) (ManualAccount, bool) {
	state, ok := r.states.Load(platformID)
	if !ok {
		return ManualAccount{}, false
	}
	return state.Manual.Load(account)
}

// UpdateLeaseEgressIP refreshes the recorded egress IP for an active manual or automatic lease
// when its exit hop still matches exit.
func (r *Router) UpdateLeaseEgressIP(platformID, account string, exit node.Hash, ip netip.Addr) {
	if r == nil || !ip.IsValid() {
		return
	}
	state, ok := r.states.Load(platformID)
	if !ok {
		return
	}
	nowNs := time.Now().UnixNano()
	var touched *LeaseEvent
	if p, ok := r.pool.GetPlatform(platformID); ok && p.AllocationPolicy == platform.AllocationPolicyManual {
		state.Manual.Compute(account, func(cur ManualAccount, loaded bool) (ManualAccount, xsync.ComputeOp) {
			if !loaded || !cur.Active(nowNs) || cur.Hops[len(cur.Hops)-1] != exit || cur.EgressIP == ip {
				return cur, xsync.CancelOp
			}
			state.IPLoadStats.Dec(cur.EgressIP)
			state.IPLoadStats.Inc(ip)
			cur.EgressIP = ip
			touched = &LeaseEvent{
				Type:       LeaseTouch,
				PlatformID: platformID,
				Account:    account,
				NodeHash:   exit,
				EgressIP:   ip,
				Manual:     true,
			}
			return cur, xsync.UpdateOp
		})
	} else {
		state.Leases.leases.Compute(account, func(cur Lease, loaded bool) (Lease, xsync.ComputeOp) {
			if !loaded || model.LeaseExpired(cur.ExpiryNs, nowNs) || cur.NodeHash != exit || cur.EgressIP == ip {
				return cur, xsync.CancelOp
			}
			state.IPLoadStats.Dec(cur.EgressIP)
			state.IPLoadStats.Inc(ip)
			cur.EgressIP = ip
			touched = &LeaseEvent{
				Type:       LeaseTouch,
				PlatformID: platformID,
				Account:    account,
				NodeHash:   exit,
				EgressIP:   ip,
			}
			return cur, xsync.UpdateOp
		})
	}
	if touched != nil {
		r.emitLeaseEvent(*touched)
	}
}

func (r *Router) RangeManualAccounts(platformID string, fn func(account string, m ManualAccount) bool) {
	state, ok := r.states.Load(platformID)
	if !ok {
		return
	}
	state.Manual.Range(fn)
}

func rangeManualLeases(state *PlatformRoutingState, fn func(account string, lease Lease) bool) bool {
	if state.Manual.Size() == 0 {
		return true
	}
	nowNs := time.Now().UnixNano()
	cont := true
	state.Manual.Range(func(account string, m ManualAccount) bool {
		if !m.Active(nowNs) {
			return true
		}
		cont = fn(account, Lease{
			NodeHash:       m.Hops[len(m.Hops)-1],
			EgressIP:       m.EgressIP,
			CreatedAtNs:    m.CreatedAtNs,
			ExpiryNs:       m.ExpiryNs,
			LastAccessedNs: m.LastAccessedNs,
		})
		return cont
	})
	return cont
}

func (r *Router) DeleteManualAccount(platformID, account string) bool {
	state, ok := r.states.Load(platformID)
	if !ok {
		return false
	}
	var removed *LeaseEvent
	deleted := false
	state.Manual.Compute(account, func(cur ManualAccount, loaded bool) (ManualAccount, xsync.ComputeOp) {
		if !loaded {
			return cur, xsync.CancelOp
		}
		deleted = true
		if cur.CreatedAtNs > 0 {
			state.IPLoadStats.Dec(cur.EgressIP)
			removed = &LeaseEvent{
				Type:        LeaseRemove,
				PlatformID:  platformID,
				Account:     account,
				NodeHash:    cur.Hops[len(cur.Hops)-1],
				EgressIP:    cur.EgressIP,
				CreatedAtNs: cur.CreatedAtNs,
				Manual:      true,
			}
		}
		return cur, xsync.DeleteOp
	})
	if removed != nil {
		r.manualPathsDirty.Store(true)
		r.emitLeaseEvent(*removed)
	}
	return deleted
}

func (r *Router) ClearManualAccounts(platformID string) {
	if r == nil {
		return
	}
	state, ok := r.states.Load(platformID)
	if !ok {
		return
	}
	state.Manual.Range(func(account string, _ ManualAccount) bool {
		r.DeleteManualAccount(platformID, account)
		return true
	})
}

func (r *Router) ResetPlatformState(platformID string) {
	if r == nil {
		return
	}
	r.ClearManualAccounts(platformID)
	r.DeleteAllLeases(platformID)
	r.states.Delete(platformID)
}

func (r *Router) sweepManualAccounts(platID string, state *PlatformRoutingState, nowNs int64, stopCh <-chan struct{}) {
	var idleTTLNs int64
	if r.manualIdleTTL != nil {
		if d := r.manualIdleTTL(); d > 0 {
			idleTTLNs = int64(d)
		}
	}
	state.Manual.Range(func(account string, m ManualAccount) bool {
		select {
		case <-stopCh:
			return false
		default:
		}
		needsExpire := m.CreatedAtNs > 0 && model.LeaseExpired(m.ExpiryNs, nowNs)
		needsEvict := !m.Active(nowNs) && idleTTLNs > 0 && nowNs-m.idleSinceNs() >= idleTTLNs
		if !needsExpire && !needsEvict {
			return true
		}
		var expired *LeaseEvent
		evictPersisted := false
		state.Manual.Compute(account, func(cur ManualAccount, loaded bool) (ManualAccount, xsync.ComputeOp) {
			if !loaded || cur.Active(nowNs) {
				return cur, xsync.CancelOp
			}
			if cur.CreatedAtNs > 0 {
				state.IPLoadStats.Dec(cur.EgressIP)
				expired = &LeaseEvent{
					Type:        LeaseExpire,
					PlatformID:  platID,
					Account:     account,
					NodeHash:    cur.Hops[len(cur.Hops)-1],
					EgressIP:    cur.EgressIP,
					CreatedAtNs: cur.CreatedAtNs,
					Manual:      true,
				}
				cur.EgressIP = netip.Addr{}
				cur.CreatedAtNs = 0
			}
			if idleTTLNs > 0 && nowNs-cur.idleSinceNs() >= idleTTLNs {
				evictPersisted = len(cur.Hops) > 0
				return cur, xsync.DeleteOp
			}
			if expired != nil {
				return cur, xsync.UpdateOp
			}
			return cur, xsync.CancelOp
		})
		if expired != nil {
			r.manualPathsDirty.Store(true)
			r.emitLeaseEvent(*expired)
		}
		if evictPersisted && r.onManualEvict != nil {
			r.onManualEvict(platID, account, nowNs)
		}
		return true
	})
}

func (r *Router) pruneExpiredManualPaths() {
	if r != nil && r.prunePaths != nil && r.manualPathsDirty.Swap(false) {
		r.prunePaths()
	}
}

// IsManualPathActive reports whether any active manual assignment currently uses pathHash.
func (r *Router) IsManualPathActive(pathHash node.Hash) bool {
	if r == nil || pathHash.IsZero() {
		return false
	}
	nowNs := time.Now().UnixNano()
	found := false
	r.states.Range(func(platID string, state *PlatformRoutingState) bool {
		p, ok := r.pool.GetPlatform(platID)
		if !ok || p.AllocationPolicy != platform.AllocationPolicyManual {
			return true
		}
		state.Manual.Range(func(_ string, m ManualAccount) bool {
			if m.Active(nowNs) && node.PathHash(m.Hops) == pathHash {
				found = true
				return false
			}
			return true
		})
		return !found
	})
	return found
}

func (r *Router) RestoreManualAssignments(rows []model.ManualAssignment) error {
	nowNs := time.Now().UnixNano()
	for _, row := range rows {
		p, ok := r.pool.GetPlatform(row.PlatformID)
		if !ok || p.AllocationPolicy != platform.AllocationPolicyManual {
			continue
		}
		hops, err := ParseManualHops(row.Hops)
		if err != nil {
			return fmt.Errorf("assignment for platform %s: %w", row.PlatformID, err)
		}
		state := r.ensurePlatformState(row.PlatformID)
		if model.LeaseExpired(row.ExpiryNs, nowNs) {
			state.Manual.Store(row.Account, ManualAccount{
				Hops:           hops,
				ExpiryNs:       row.ExpiryNs,
				LastAccessedNs: row.CreatedAtNs,
			})
			continue
		}
		exit := hops[len(hops)-1]
		var ip netip.Addr
		if entry, ok := r.pool.GetEntry(exit); ok {
			ip = entry.GetEgressIP()
		}
		state.IPLoadStats.Inc(ip)
		state.Manual.Store(row.Account, ManualAccount{
			Hops:           hops,
			EgressIP:       ip,
			CreatedAtNs:    row.CreatedAtNs,
			ExpiryNs:       row.ExpiryNs,
			LastAccessedNs: row.CreatedAtNs,
		})
	}
	return nil
}
