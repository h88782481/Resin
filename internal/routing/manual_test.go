package routing

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/testutil"
	"github.com/sagernet/sing-box/adapter"
)

func TestManualLeaseLifecycle(t *testing.T) {
	pool := newRouterTestPool()
	p := platform.NewConfiguredPlatform(platform.DefaultPlatformID, platform.DefaultPlatformName, node.TagFilter{}, nil, 0,
		"TREAT_AS_EMPTY", "RANDOM", "", string(platform.AllocationPolicyManual), false)
	pool.addPlatform(p)
	first, a := newRoutableEntry(t, `{"id":"first"}`, "192.0.2.1")
	exit, b := newRoutableEntry(t, `{"id":"exit"}`, "192.0.2.2")
	pool.addEntry(first, a)
	pool.addEntry(exit, b)
	pool.rebuildPlatformView(p)

	var resolved []*node.NodeEntry
	var idleTTL time.Duration
	var evicted []string
	var expireCount int
	var pruneCalls int
	stubOutbound := testutil.NewNoopOutbound()
	r := NewRouter(RouterConfig{
		Pool:          pool,
		Authorities:   func() []string { return []string{"cloudflare.com"} },
		P2CWindow:     func() time.Duration { return 10 * time.Minute },
		ManualIdleTTL: func() time.Duration { return idleTTL },
		OnManualEvict: func(platformID, account string, _ int64) {
			evicted = append(evicted, platformID+"/"+account)
		},
		OnLeaseEvent: func(e LeaseEvent) {
			if e.Manual && e.Type == LeaseExpire {
				expireCount++
			}
		},
		ResolvePath: func(nodes []*node.NodeEntry) (adapter.Outbound, error) {
			resolved = nodes
			return stubOutbound, nil
		},
		PrunePaths: func() {
			pruneCalls++
		},
	})
	key := model.LeaseKey{PlatformID: p.ID, Account: " alice "}

	// Cached automatic leases for a manual platform must be ignored on restore.
	r.RestoreLeases([]model.Lease{{PlatformID: p.ID, Account: key.Account, NodeHash: exit.Hex(), EgressIP: b.GetEgressIP().String()}})
	if _, ok := r.GetManualAccount(p.ID, key.Account); ok {
		t.Fatal("automatic lease was restored onto manual platform")
	}

	for _, account := range []string{"", "   ", key.Account} {
		if _, err := r.RouteRequest(p.Name, account, "example.com"); !errors.Is(err, ErrAssignmentRequired) {
			t.Fatalf("unassigned account %q: %v", account, err)
		}
	}
	if _, ok := r.GetManualAccount(p.ID, "   "); ok {
		t.Fatal("whitespace-only account must not enter manual table")
	}
	nowNs := time.Now().UnixNano()
	if acct, ok := r.GetManualAccount(p.ID, key.Account); !ok || acct.Active(nowNs) || len(acct.Hops) != 0 || len(r.SnapshotIPLoad(p.ID)) != 0 {
		t.Fatal("unassigned account must be inactive without hops")
	}

	row := model.ManualAssignment{LeaseKey: key, Hops: []string{first.Hex(), exit.Hex()}, CreatedAtNs: nowNs}
	if err := r.RestoreManualAssignments([]model.ManualAssignment{row}); err != nil {
		t.Fatal(err)
	}
	wantPathHash := node.PathHash([]node.Hash{first, exit})
	if !r.IsManualPathActive(wantPathHash) {
		t.Fatal("expected restored manual path to be active")
	}
	if r.ReadLease(key) != nil {
		t.Fatal("manual lease must not be exposed as cache.db weak lease")
	}
	if _, err := r.RouteRequest(p.Name, "alice", "example.com"); !errors.Is(err, ErrAssignmentRequired) {
		t.Fatalf("grant crossed account boundaries: %v", err)
	}
	NewLeaseCleaner(r).sweep()
	res, err := r.RouteRequest(p.Name, key.Account, "example.com")
	if err != nil || res.NodeHash != exit || !res.ChainProxy || res.NodeVersion != 0 || res.Outbound != stubOutbound || !slices.Equal(resolved, []*node.NodeEntry{a, b}) {
		t.Fatalf("restored route: %+v, %v", res, err)
	}
	if got := r.SnapshotIPLoad(p.ID)[b.GetEgressIP()]; got != 1 {
		t.Fatalf("expected egress IP load=1, got %d", got)
	}

	pool.removeEntry(first)
	if _, err := r.RouteRequest(p.Name, key.Account, "example.com"); !errors.Is(err, ErrNoAvailableNodes) {
		t.Fatalf("missing first hop allowed a route: %v", err)
	}
	pool.addEntry(first, a)
	if res, err := r.RouteRequest(p.Name, key.Account, "example.com"); err != nil || res.NodeHash != exit {
		t.Fatalf("route after hop recovery: %+v, %v", res, err)
	}

	// Expiry returns the account to inactive while preserving hops, then idle sweep cleans up.
	now := time.Now()
	r.StoreManualLease(p.ID, key.Account, []node.Hash{first, exit}, now.Add(-2*time.Hour).UnixNano(), now.Add(-2*time.Millisecond).UnixNano())
	// Create an unassigned account that is already idle past 1ms.
	_, _ = r.RouteRequest(p.Name, "ghost", "example.com")
	time.Sleep(5 * time.Millisecond)

	// Idle TTL = 1h: expired assignment stays pending (since expiry was only ~7ms ago, even though created 2h ago).
	idleTTL = time.Hour
	cleaner := NewLeaseCleaner(r)
	cleaner.sweep()
	if expireCount != 1 || pruneCalls != 1 {
		t.Fatalf("expected 1 manual LeaseExpire and 1 batched prune, got expire=%d prune=%d", expireCount, pruneCalls)
	}
	remembered, ok := r.GetManualAccount(p.ID, key.Account)
	if !ok || remembered.Active(time.Now().UnixNano()) || !slices.Equal(remembered.Hops, []node.Hash{first, exit}) || len(r.SnapshotIPLoad(p.ID)) != 0 || r.IsManualPathActive(wantPathHash) {
		t.Fatalf("expired assignment state: ok=%v manual=%+v", ok, remembered)
	}
	if len(evicted) != 0 {
		t.Fatalf("unexpected eviction before idle TTL: %v", evicted)
	}

	// Lowering idle TTL to 1ms evicts both the unassigned account (memory only) and the expired persisted assignment.
	idleTTL = time.Millisecond
	cleaner.sweep()
	if _, ok := r.GetManualAccount(p.ID, "ghost"); ok {
		t.Fatal("expected idle unassigned account to be evicted")
	}
	if _, ok := r.GetManualAccount(p.ID, key.Account); ok {
		t.Fatal("expected idle expired manual assignment to be evicted")
	}
	if !slices.Equal(evicted, []string{p.ID + "/" + key.Account}) {
		t.Fatalf("expected persisted eviction callback only for assigned account, got %v", evicted)
	}
}
