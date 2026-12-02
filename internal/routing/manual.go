package routing

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/puzpuzpuz/xsync/v4"
)

var ErrAssignmentRequired = errors.New("manual node assignment required")

// ManualAccount is a read-only view combining active manual leases in LeaseTable
// and unassigned/expired accounts in Pending.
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

func manualViewFromLease(l Lease) ManualAccount {
	return ManualAccount{
		Hops:           l.Hops,
		EgressIP:       l.EgressIP,
		CreatedAtNs:    l.CreatedAtNs,
		ExpiryNs:       l.ExpiryNs,
		LastAccessedNs: l.LastAccessedNs,
	}
}

func manualViewFromPending(p PendingManual) ManualAccount {
	return ManualAccount{
		Hops:           p.Hops,
		LastAccessedNs: p.LastSeenNs,
	}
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

func (r *Router) adjustPathRef(hops []node.Hash, delta int, immediate bool) {
	if r != nil && r.onPathRef != nil && len(hops) > 0 {
		r.onPathRef(node.PathHash(hops), delta, immediate)
	}
}

func (r *Router) sweepUnusedPaths() {
	if r != nil && r.onSweepPaths != nil {
		r.onSweepPaths()
	}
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
		if !ok || !p.View().Contains(h) {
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
		hops        []node.Hash
		nodes       []*node.NodeEntry
		exit        *node.NodeEntry
		ip          netip.Addr
		expiredHops []node.Hash
		expired     *LeaseEvent
		touched     *LeaseEvent
		routeErr    error
		hadLease    bool
	)
	state.Leases.leases.Compute(account, func(cur Lease, loaded bool) (Lease, xsync.ComputeOp) {
		if curPlat, ok := r.pool.GetPlatform(p.ID); !ok || curPlat.AllocationPolicy != platform.AllocationPolicyManual {
			routeErr = ErrNoAvailableNodes
			return cur, xsync.CancelOp
		}
		if !loaded {
			return cur, xsync.CancelOp
		}
		hadLease = true
		if !cur.IsManual() || model.LeaseExpired(cur.ExpiryNs, nowNs) {
			state.Leases.stats.Dec(cur.EgressIP)
			if cur.IsManual() {
				expiredHops = cur.Hops
				state.Pending.Store(account, PendingManual{
					Hops:       cur.Hops,
					LastSeenNs: nowNs,
				})
				expired = &LeaseEvent{
					Type:        LeaseExpire,
					PlatformID:  p.ID,
					Account:     account,
					NodeHash:    cur.NodeHash,
					EgressIP:    cur.EgressIP,
					CreatedAtNs: cur.CreatedAtNs,
					Manual:      true,
				}
			}
			routeErr = ErrAssignmentRequired
			return cur, xsync.DeleteOp
		}
		var err error
		nodes, err = r.ManualNodes(p, cur.Hops)
		if err != nil {
			routeErr = err
			return cur, xsync.CancelOp
		}
		hops = cur.Hops
		exit = nodes[len(nodes)-1]
		ip = cur.EgressIP
		if (len(cur.Hops) == 1 && exit.RoutingRole() != node.RoleChain) || !ip.IsValid() {
			ip = exit.GetEgressIP()
		}
		if cur.EgressIP != ip {
			state.Leases.stats.Dec(cur.EgressIP)
			state.Leases.stats.Inc(ip)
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

	if !hadLease && routeErr == nil {
		state.Pending.Compute(account, func(cur PendingManual, _ bool) (PendingManual, xsync.ComputeOp) {
			cur.LastSeenNs = nowNs
			return cur, xsync.UpdateOp
		})
		return RouteResult{}, ErrAssignmentRequired
	}
	if len(expiredHops) > 0 {
		r.adjustPathRef(expiredHops, -1, false)
	}
	if expired != nil {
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
		res.Hops = hops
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
	next := Lease{
		NodeHash:       exit,
		Hops:           hops,
		EgressIP:       ip,
		CreatedAtNs:    createdAtNs,
		ExpiryNs:       expiryNs,
		LastAccessedNs: createdAtNs,
	}
	r.adjustPathRef(hops, +1, false)

	stored := false
	eventType := LeaseCreate
	var oldHops []node.Hash
	var finalIP netip.Addr
	state.Leases.leases.Compute(account, func(cur Lease, loaded bool) (Lease, xsync.ComputeOp) {
		if p, ok := r.pool.GetPlatform(platformID); !ok || p.AllocationPolicy != platform.AllocationPolicyManual {
			return cur, xsync.CancelOp
		}
		stored = true
		updated := next
		if loaded {
			if !updated.EgressIP.IsValid() && slices.Equal(cur.Hops, hops) {
				updated.EgressIP = cur.EgressIP
			}
			state.Leases.stats.Dec(cur.EgressIP)
			oldHops = cur.Hops
			eventType = LeaseReplace
		}
		finalIP = updated.EgressIP
		state.Leases.stats.Inc(finalIP)
		state.Pending.Delete(account)
		return updated, xsync.UpdateOp
	})
	if !stored {
		r.adjustPathRef(hops, -1, true)
		return false
	}
	if len(oldHops) > 0 {
		r.adjustPathRef(oldHops, -1, true)
	}
	r.emitLeaseEvent(LeaseEvent{
		Type:        eventType,
		PlatformID:  platformID,
		Account:     account,
		NodeHash:    exit,
		EgressIP:    finalIP,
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
	if lease, ok := state.Leases.GetLease(account); ok && lease.IsManual() {
		return manualViewFromLease(lease), true
	}
	if pending, ok := state.Pending.Load(account); ok {
		return manualViewFromPending(pending), true
	}
	return ManualAccount{}, false
}

// UpdateLeaseEgressIP refreshes the recorded egress IP for an active automatic or manual lease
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
	state.Leases.leases.Compute(account, func(cur Lease, loaded bool) (Lease, xsync.ComputeOp) {
		if !loaded || model.LeaseExpired(cur.ExpiryNs, nowNs) || cur.NodeHash != exit || cur.EgressIP == ip {
			return cur, xsync.CancelOp
		}
		state.Leases.stats.Dec(cur.EgressIP)
		state.Leases.stats.Inc(ip)
		cur.EgressIP = ip
		touched = &LeaseEvent{
			Type:       LeaseTouch,
			PlatformID: platformID,
			Account:    account,
			NodeHash:   exit,
			EgressIP:   ip,
			Manual:     cur.IsManual(),
		}
		return cur, xsync.UpdateOp
	})
	if touched != nil {
		r.emitLeaseEvent(*touched)
	}
}

func (r *Router) RangeManualAccounts(platformID string, fn func(account string, m ManualAccount) bool) {
	state, ok := r.states.Load(platformID)
	if !ok {
		return
	}
	cont := true
	state.Leases.Range(func(account string, l Lease) bool {
		if !l.IsManual() {
			return true
		}
		cont = fn(account, manualViewFromLease(l))
		return cont
	})
	if !cont {
		return
	}
	state.Pending.Range(func(account string, p PendingManual) bool {
		if _, active := state.Leases.GetLease(account); active {
			return true
		}
		return fn(account, manualViewFromPending(p))
	})
}

func (r *Router) DeleteManualAccount(platformID, account string) bool {
	state, ok := r.states.Load(platformID)
	if !ok {
		return false
	}
	deletedLease := r.DeleteLease(platformID, account)
	_, deletedPending := state.Pending.LoadAndDelete(account)
	return deletedLease || deletedPending
}

func (r *Router) ClearManualAccounts(platformID string) {
	if r == nil {
		return
	}
	state, ok := r.states.Load(platformID)
	if !ok {
		return
	}
	state.Pending.Clear()
	r.DeleteAllLeases(platformID)
}

func (r *Router) ResetPlatformState(platformID string) {
	if r == nil {
		return
	}
	r.ClearManualAccounts(platformID)
	r.states.Delete(platformID)
}

func (r *Router) sweepManualPending(platID string, state *PlatformRoutingState, nowNs int64, stopCh <-chan struct{}) {
	var idleTTLNs int64
	if r.manualIdleTTL != nil {
		if d := r.manualIdleTTL(); d > 0 {
			idleTTLNs = int64(d)
		}
	}
	if idleTTLNs <= 0 {
		return
	}
	state.Pending.Range(func(account string, p PendingManual) bool {
		select {
		case <-stopCh:
			return false
		default:
		}
		if nowNs-p.LastSeenNs < idleTTLNs {
			return true
		}
		evictPersisted := false
		state.Pending.Compute(account, func(cur PendingManual, loaded bool) (PendingManual, xsync.ComputeOp) {
			if !loaded || nowNs-cur.LastSeenNs < idleTTLNs {
				return cur, xsync.CancelOp
			}
			if _, active := state.Leases.GetLease(account); !active {
				evictPersisted = len(cur.Hops) > 0
			}
			return cur, xsync.DeleteOp
		})
		if evictPersisted && r.onManualEvict != nil {
			r.onManualEvict(platID, account, nowNs)
		}
		return true
	})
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
			state.Pending.Store(row.Account, PendingManual{
				Hops:       hops,
				LastSeenNs: row.ExpiryNs,
			})
			continue
		}
		exit := hops[len(hops)-1]
		var ip netip.Addr
		if entry, ok := r.pool.GetEntry(exit); ok {
			ip = entry.GetEgressIP()
		}
		r.adjustPathRef(hops, +1, false)
		state.Leases.CreateLease(row.Account, Lease{
			NodeHash:       exit,
			Hops:           hops,
			EgressIP:       ip,
			CreatedAtNs:    row.CreatedAtNs,
			ExpiryNs:       row.ExpiryNs,
			LastAccessedNs: row.CreatedAtNs,
		})
	}
	return nil
}
