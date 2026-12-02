package service

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/probe"
	"github.com/Resinat/Resin/internal/routing"
)

const leaseProbeTraceURL = "https://cloudflare.com/cdn-cgi/trace"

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
		if (len(m.Hops) == 1 && entry.RoutingRole() != node.RoleChain) || !ip.IsValid() {
			if current := entry.GetEgressIP(); current.IsValid() {
				ip = current
			}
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

func (s *ControlPlaneService) listManualLeases(platformID string) []LeaseResponse {
	nowNs := time.Now().UnixNano()
	result := []LeaseResponse{}
	s.Router.RangeManualAccounts(platformID, func(account string, m routing.ManualAccount) bool {
		result = append(result, s.manualAccountToResponse(platformID, account, m, nowNs))
		return true
	})
	return result
}

func (s *ControlPlaneService) getManualLease(platformID, account string) (*LeaseResponse, error) {
	m, ok := s.Router.GetManualAccount(platformID, account)
	if !ok {
		return nil, notFound("lease not found")
	}
	resp := s.manualAccountToResponse(platformID, account, m, time.Now().UnixNano())
	return &resp, nil
}

func (s *ControlPlaneService) deleteManualLease(platformID, account string) error {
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

func (s *ControlPlaneService) deleteAllManualLeases(platformID string) error {
	if s.Engine != nil {
		if err := s.Engine.ClearManualAssignments(platformID); err != nil {
			return internal("clear manual assignments", err)
		}
	}
	s.Router.ClearManualAccounts(platformID)
	return nil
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
	isManual := p.AllocationPolicy == platform.AllocationPolicyManual
	var hops []node.Hash
	if isManual {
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

	pooledSingle := !isManual || (len(nodes) == 1 && nodes[0].RoutingRole() != node.RoleChain)
	if pooledSingle && s.ProbeMgr != nil && traceURL == leaseProbeTraceURL {
		entry := nodes[0]
		res, err := s.ProbeMgr.ProbeEgressSync(entry.Hash)
		if err != nil {
			return nil, internal(fmt.Sprintf("lease probe failed: %v", err), err)
		}
		if ip, err := netip.ParseAddr(res.EgressIP); err == nil {
			s.Router.UpdateLeaseEgressIP(platformID, account, entry.Hash, ip)
		}
		region := entry.GetRegion(nil)
		if s.GeoIP != nil {
			region = entry.GetRegion(s.GeoIP.Lookup)
		}
		return &LeaseProbeResponse{
			EgressIP:       res.EgressIP,
			Region:         region,
			TotalLatencyMs: res.LatencyEwmaMs,
			Hops: []LeaseHopProbe{{
				Hash:      entry.Hash.Hex(),
				Tag:       s.resolveLeaseNodeTag(entry.Hash),
				LatencyMs: res.LatencyEwmaMs,
			}},
		}, nil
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
	s.Router.UpdateLeaseEgressIP(platformID, account, exitEntry.Hash, ip)
	if s.ProbeMgr != nil {
		for _, entry := range nodes {
			if entry.IsCircuitOpen() || !entry.HasOutbound() {
				s.ProbeMgr.TriggerImmediateLatencyProbe(entry.Hash)
				if !entry.GetEgressIP().IsValid() {
					s.ProbeMgr.TriggerImmediateEgressProbe(entry.Hash)
				}
			}
		}
	}

	var region string
	if loc != nil && strings.TrimSpace(*loc) != "" {
		region = strings.ToLower(strings.TrimSpace(*loc))
	} else if s.GeoIP != nil {
		region = s.GeoIP.Lookup(ip)
	}

	hopResults := make([]LeaseHopProbe, len(hops))
	for i, h := range hops {
		hopResults[i] = LeaseHopProbe{
			Hash:      h.Hex(),
			Tag:       s.resolveLeaseNodeTag(h),
			LatencyMs: float64(res.HopLatencies[i]) / float64(time.Millisecond),
		}
	}

	return &LeaseProbeResponse{
		EgressIP:       ip.String(),
		Region:         region,
		TotalLatencyMs: float64(res.TotalLatency) / float64(time.Millisecond),
		Hops:           hopResults,
	}, nil
}
