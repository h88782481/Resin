package service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/probe"
	"github.com/Resinat/Resin/internal/routing"
)

const leaseProbeTraceURL = "https://cloudflare.com/cdn-cgi/trace"

// ------------------------------------------------------------------
// Leases
// ------------------------------------------------------------------

// LeaseResponse is the API response for a lease.
type LeaseResponse struct {
	PlatformID   string     `json:"platform_id"`
	Account      string     `json:"account"`
	NodeHash     string     `json:"node_hash"`
	NodeTag      string     `json:"node_tag"`
	EgressIP     string     `json:"egress_ip"`
	Expiry       string     `json:"expiry"`
	LastAccessed string     `json:"last_accessed"`
	Hops         []LeaseHop `json:"hops,omitempty"`
}

// LeaseHop is one manual hop in dial order; the last hop is the exit.
type LeaseHop struct {
	Hash string `json:"hash"`
	Tag  string `json:"tag"`
}

// LeaseHopProbe reports the segment latency added by a single hop in a probed lease path.
type LeaseHopProbe struct {
	Hash      string  `json:"hash"`
	Tag       string  `json:"tag"`
	LatencyMs float64 `json:"latency_ms"`
}

// LeaseProbeResponse reports per-hop latencies and the measured exit IP of the last hop.
type LeaseProbeResponse struct {
	EgressIP       string          `json:"egress_ip"`
	Region         string          `json:"region,omitempty"`
	TotalLatencyMs float64         `json:"total_latency_ms"`
	Hops           []LeaseHopProbe `json:"hops"`
}

func leaseToResponse(lease model.Lease, nodeTag string) LeaseResponse {
	return LeaseResponse{
		PlatformID:   lease.PlatformID,
		Account:      lease.Account,
		NodeHash:     lease.NodeHash,
		NodeTag:      nodeTag,
		EgressIP:     lease.EgressIP,
		Expiry:       formatLeaseExpiry(lease.ExpiryNs),
		LastAccessed: time.Unix(0, lease.LastAccessedNs).UTC().Format(time.RFC3339Nano),
	}
}

func formatLeaseExpiry(ns int64) string {
	if ns == 0 {
		return ""
	}
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}

func (s *ControlPlaneService) resolveLeaseNodeTag(hash node.Hash) string {
	if s == nil || s.Pool == nil {
		return ""
	}
	return s.Pool.ResolveNodeDisplayTag(hash)
}

func (s *ControlPlaneService) resolveLeaseNodeTagFromHex(hashHex string) string {
	hash, err := node.ParseHex(hashHex)
	if err != nil {
		return ""
	}
	return s.resolveLeaseNodeTag(hash)
}

func (s *ControlPlaneService) formatHops(hops []node.Hash) []LeaseHop {
	if len(hops) == 0 {
		return nil
	}
	out := make([]LeaseHop, len(hops))
	for i, h := range hops {
		out[i] = LeaseHop{Hash: h.Hex(), Tag: s.resolveLeaseNodeTag(h)}
	}
	return out
}

func (s *ControlPlaneService) manualAccountToResponse(platformID, account string, m routing.ManualAccount, nowNs int64) LeaseResponse {
	hops := s.formatHops(m.Hops)
	resp := LeaseResponse{
		PlatformID:   platformID,
		Account:      account,
		LastAccessed: time.Unix(0, m.LastAccessedNs).UTC().Format(time.RFC3339Nano),
		Hops:         hops,
	}
	if !m.Active(nowNs) {
		return resp
	}
	exit := m.Hops[len(m.Hops)-1]
	ip := m.EgressIP
	if entry, ok := s.Pool.GetEntry(exit); ok {
		if current := entry.GetEgressIP(); current.IsValid() {
			ip = current
		}
	}
	resp.NodeHash = exit.Hex()
	resp.NodeTag = hops[len(hops)-1].Tag
	resp.Expiry = formatLeaseExpiry(m.ExpiryNs)
	if ip.IsValid() {
		resp.EgressIP = ip.String()
	}
	return resp
}

// ListLeases returns all leases for a platform, or manual accounts on manual platforms.
func (s *ControlPlaneService) ListLeases(platformID string) ([]LeaseResponse, error) {
	p, ok := s.Pool.GetPlatform(platformID)
	if !ok {
		return nil, notFound("platform not found")
	}
	if p.AllocationPolicy == platform.AllocationPolicyManual {
		nowNs := time.Now().UnixNano()
		result := []LeaseResponse{}
		s.Router.RangeManualAccounts(platformID, func(account string, m routing.ManualAccount) bool {
			result = append(result, s.manualAccountToResponse(platformID, account, m, nowNs))
			return true
		})
		return result, nil
	}
	var result []LeaseResponse
	s.Router.RangeLeases(platformID, func(account string, lease routing.Lease) bool {
		result = append(result, leaseToResponse(model.Lease{
			PlatformID:     platformID,
			Account:        account,
			NodeHash:       lease.NodeHash.Hex(),
			EgressIP:       lease.EgressIP.String(),
			ExpiryNs:       lease.ExpiryNs,
			LastAccessedNs: lease.LastAccessedNs,
		}, s.resolveLeaseNodeTag(lease.NodeHash)))
		return true
	})
	return result, nil
}

// GetLease returns a single lease.
func (s *ControlPlaneService) GetLease(platformID, account string) (*LeaseResponse, error) {
	p, ok := s.Pool.GetPlatform(platformID)
	if !ok {
		return nil, notFound("platform not found")
	}
	if p.AllocationPolicy == platform.AllocationPolicyManual {
		m, ok := s.Router.GetManualAccount(platformID, account)
		if !ok {
			return nil, notFound("lease not found")
		}
		resp := s.manualAccountToResponse(platformID, account, m, time.Now().UnixNano())
		return &resp, nil
	}
	ml := s.Router.ReadLease(model.LeaseKey{PlatformID: platformID, Account: account})
	if ml == nil {
		return nil, notFound("lease not found")
	}
	resp := leaseToResponse(*ml, s.resolveLeaseNodeTagFromHex(ml.NodeHash))
	return &resp, nil
}

// AssignLease binds an ordered node path to an account on a manual platform.
func (s *ControlPlaneService) AssignLease(platformID, account string, rawHops []string) error {
	if strings.TrimSpace(account) == "" {
		return invalidArg("account: must be non-empty")
	}
	p, ok := s.Pool.GetPlatform(platformID)
	if !ok {
		return notFound("platform not found")
	}
	if p.AllocationPolicy != platform.AllocationPolicyManual {
		return conflict("platform does not use manual allocation")
	}
	hops, err := routing.ParseManualHops(rawHops)
	if err != nil {
		return invalidArg(err.Error())
	}
	nodes, err := s.Router.ManualNodes(p, hops)
	if err != nil {
		return invalidArg(err.Error())
	}
	commitPath := func(bool) {}
	if s.OutboundMgr != nil {
		commitPath, err = s.OutboundMgr.PreparePath(nodes)
		if err != nil {
			return invalidArg(err.Error())
		}
	}
	now := time.Now()
	createdAtNs := now.UnixNano()
	expiryNs := routing.LeaseExpiry(now, p.StickyTTLNs)
	if s.Engine != nil {
		canonicalHops := make([]string, len(hops))
		for i, h := range hops {
			canonicalHops[i] = h.Hex()
		}
		saved, err := s.Engine.SaveManualAssignment(model.ManualAssignment{
			LeaseKey:    model.LeaseKey{PlatformID: platformID, Account: account},
			Hops:        canonicalHops,
			CreatedAtNs: createdAtNs,
			ExpiryNs:    expiryNs,
		})
		if err != nil {
			commitPath(false)
			return internal("save manual assignment", err)
		}
		if !saved {
			commitPath(false)
			if _, exists := s.Pool.GetPlatform(platformID); !exists {
				return notFound("platform not found")
			}
			return conflict("platform does not use manual allocation")
		}
	}
	if !s.Router.StoreManualLease(platformID, account, hops, createdAtNs, expiryNs) {
		commitPath(false)
		return conflict("platform does not use manual allocation")
	}
	commitPath(true)
	return nil
}

// ProbeLease tests an account's assigned hop chain, returning per-hop latencies
// and refreshing the lease's egress IP from the last hop.
func (s *ControlPlaneService) ProbeLease(platformID, account string) (*LeaseProbeResponse, error) {
	return s.probeLeaseAt(platformID, account, leaseProbeTraceURL)
}

func (s *ControlPlaneService) probeLeaseAt(platformID, account, traceURL string) (*LeaseProbeResponse, error) {
	p, ok := s.Pool.GetPlatform(platformID)
	if !ok {
		return nil, notFound("platform not found")
	}
	nowNs := time.Now().UnixNano()
	var hops []node.Hash
	if p.AllocationPolicy == platform.AllocationPolicyManual {
		m, exists := s.Router.GetManualAccount(platformID, account)
		if !exists {
			return nil, notFound("lease not found")
		}
		if !m.Active(nowNs) {
			return nil, conflict("account has no active node assignment")
		}
		hops = m.Hops
	} else {
		ml := s.Router.ReadLease(model.LeaseKey{PlatformID: platformID, Account: account})
		if ml == nil || model.LeaseExpired(ml.ExpiryNs, nowNs) {
			return nil, notFound("lease not found")
		}
		h, err := node.ParseHex(ml.NodeHash)
		if err != nil {
			return nil, invalidArg("node_hash: invalid format")
		}
		hops = []node.Hash{h}
	}

	nodes := make([]*node.NodeEntry, len(hops))
	for i, h := range hops {
		entry, exists := s.Pool.GetEntry(h)
		if !exists {
			return nil, notFound(fmt.Sprintf("hop %d: node not found", i+1))
		}
		nodes[i] = entry
	}
	if s.OutboundMgr == nil {
		return nil, internal("outbound manager not configured", nil)
	}

	timeout := 15 * time.Second
	if s.EnvCfg != nil && s.EnvCfg.ProbeTimeout > 0 {
		timeout = s.EnvCfg.ProbeTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	res, err := s.OutboundMgr.ProbePath(ctx, nodes, traceURL)
	if err != nil {
		return nil, internal(fmt.Sprintf("lease probe failed: %v", err), err)
	}
	ip, loc, err := probe.ParseCloudflareTrace(res.Body)
	if err != nil {
		return nil, internal(fmt.Sprintf("parse egress IP: %v", err), err)
	}

	exitEntry := nodes[len(nodes)-1]
	s.Pool.ApplyFeedback(exitEntry.Hash, exitEntry.RoutingVersion(), node.Feedback{
		Egress: true,
		IP:     &ip,
		Region: loc,
	})
	s.Router.UpdateLeaseEgressIP(platformID, account, exitEntry.Hash, ip)

	region := exitEntry.GetRegion(nil)
	if s.GeoIP != nil {
		region = exitEntry.GetRegion(s.GeoIP.Lookup)
	}

	hopResults := make([]LeaseHopProbe, len(hops))
	for i, h := range hops {
		var d time.Duration
		if i < len(res.HopLatencies) {
			d = res.HopLatencies[i]
		}
		hopResults[i] = LeaseHopProbe{
			Hash:      h.Hex(),
			Tag:       s.resolveLeaseNodeTag(h),
			LatencyMs: float64(d) / float64(time.Millisecond),
		}
	}

	return &LeaseProbeResponse{
		EgressIP:       ip.String(),
		Region:         region,
		TotalLatencyMs: float64(res.TotalLatency) / float64(time.Millisecond),
		Hops:           hopResults,
	}, nil
}

// InheritLeaseByPlatformName copies a valid parent lease onto newAccount.
func (s *ControlPlaneService) InheritLeaseByPlatformName(platformName, parentAccount, newAccount string) error {
	platformName = strings.TrimSpace(platformName)
	if platformName == "" {
		return invalidArg("platform: must be non-empty")
	}
	parentAccount = strings.TrimSpace(parentAccount)
	if parentAccount == "" {
		return invalidArg("parent_account: must be non-empty")
	}
	newAccount = strings.TrimSpace(newAccount)
	if newAccount == "" {
		return invalidArg("new_account: must be non-empty")
	}
	if parentAccount == newAccount {
		return invalidArg("new_account: must differ from parent_account")
	}

	plat, ok := s.Pool.GetPlatformByName(platformName)
	if !ok || plat == nil {
		return notFound("platform not found")
	}
	if plat.AllocationPolicy == platform.AllocationPolicyManual {
		return conflict("manual leases can only be assigned by an administrator")
	}

	parentLease := s.Router.ReadLease(model.LeaseKey{
		PlatformID: plat.ID,
		Account:    parentAccount,
	})
	nowNs := time.Now().UnixNano()
	if parentLease == nil || model.LeaseExpired(parentLease.ExpiryNs, nowNs) {
		return notFound("parent lease not found")
	}

	next := *parentLease
	next.Account = newAccount
	if err := s.Router.UpsertLease(next); err != nil {
		return internal("inherit lease", err)
	}

	return nil
}

// DeleteLease removes a single lease or pending manual account.
func (s *ControlPlaneService) DeleteLease(platformID, account string) error {
	p, ok := s.Pool.GetPlatform(platformID)
	if !ok {
		return notFound("platform not found")
	}
	if p.AllocationPolicy == platform.AllocationPolicyManual {
		if _, ok := s.Router.GetManualAccount(platformID, account); !ok {
			return notFound("lease not found")
		}
		if s.Engine != nil {
			if err := s.Engine.DeleteManualAssignment(platformID, account); err != nil {
				return internal("delete manual assignment", err)
			}
		}
		s.Router.DeleteManualAccount(platformID, account)
		return nil
	}
	if !s.Router.DeleteLease(platformID, account) {
		return notFound("lease not found")
	}
	return nil
}

// DeleteAllLeases removes all leases for a platform.
func (s *ControlPlaneService) DeleteAllLeases(platformID string) error {
	p, ok := s.Pool.GetPlatform(platformID)
	if !ok {
		return notFound("platform not found")
	}
	if p.AllocationPolicy == platform.AllocationPolicyManual {
		if s.Engine != nil {
			if err := s.Engine.ClearManualAssignments(platformID); err != nil {
				return internal("clear manual assignments", err)
			}
		}
		s.Router.ClearManualAccounts(platformID)
		return nil
	}
	s.Router.DeleteAllLeases(platformID)
	return nil
}

// IPLoadEntry is the API response for IP load stats.
type IPLoadEntry struct {
	EgressIP   string `json:"egress_ip"`
	LeaseCount int64  `json:"lease_count"`
}

// GetIPLoad returns IP load stats for a platform.
func (s *ControlPlaneService) GetIPLoad(platformID string) ([]IPLoadEntry, error) {
	if _, ok := s.Pool.GetPlatform(platformID); !ok {
		return nil, notFound("platform not found")
	}
	snapshot := s.Router.SnapshotIPLoad(platformID)
	result := make([]IPLoadEntry, 0, len(snapshot))
	for ip, count := range snapshot {
		result = append(result, IPLoadEntry{
			EgressIP:   ip.String(),
			LeaseCount: count,
		})
	}
	return result, nil
}
