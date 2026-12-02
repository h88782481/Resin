package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
)

func TestManualLeaseControlPlane(t *testing.T) {
	srv, cp, _ := newControlPlaneTestServer(t)
	cp.OutboundMgr = outbound.NewOutboundManager(cp.Pool, &testutil.StubOutboundBuilder{})
	defer cp.OutboundMgr.Close()

	const name = "manual-assignment"
	const account = " alice "
	create := doJSONRequest(t, srv, http.MethodPost, "/api/v1/platforms", map[string]string{
		"name": name, "allocation_policy": "MANUAL", "sticky_ttl": "0",
	}, true)
	if create.Code != http.StatusCreated {
		t.Fatal(create.Body.String())
	}
	id := decodeJSONMap(t, create)["id"].(string)

	const raw = `{"type":"http","server":"192.0.2.1","server_port":8080}`
	sub := subscription.NewSubscription("s", "s", "", true, false)
	cp.SubMgr.Register(sub)
	addNodeForNodeListTest(t, cp, sub, raw, "192.0.2.1")
	markNodeHealthyForNodeListTest(t, cp, raw)
	hash := node.HashFromRawOptions([]byte(raw))
	entry, _ := cp.Pool.GetEntry(hash)
	entry.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
	cp.Pool.NotifyNodeDirty(hash)

	if _, err := cp.Router.RouteRequest(name, account, "example.com"); !errors.Is(err, routing.ErrAssignmentRequired) {
		t.Fatalf("first request: %v", err)
	}
	base := "/api/v1/platforms/" + id
	path := base + "/leases/" + url.PathEscape(account)
	checkRow := func(wantNode string, wantHops int) {
		t.Helper()
		list := decodeJSONMap(t, doJSONRequest(t, srv, http.MethodGet, base+"/leases", nil, true))
		detail := decodeJSONMap(t, doJSONRequest(t, srv, http.MethodGet, path, nil, true))
		items := list["items"].([]any)
		if len(items) != 1 || !reflect.DeepEqual(items[0], detail) || detail["account"] != account || detail["node_hash"] != wantNode || detail["expiry"] != "" {
			t.Fatalf("list=%v detail=%v, want node %q", items, detail, wantNode)
		}
		hops, _ := detail["hops"].([]any)
		if len(hops) != wantHops || (wantHops != 0 && hops[0].(map[string]any)["hash"] != hash.Hex()) {
			t.Fatalf("unexpected hops: %v", hops)
		}
	}
	checkRow("", 0)
	if rec := doJSONRequest(t, srv, http.MethodPost, path+"/actions/probe", nil, false); rec.Code != http.StatusUnauthorized {
		t.Fatalf("probe without admin token: %d", rec.Code)
	}
	if rec := doJSONRequest(t, srv, http.MethodPost, path+"/actions/probe", nil, true); rec.Code != http.StatusConflict {
		t.Fatalf("probe unassigned manual account: got %d, want 409 (%s)", rec.Code, rec.Body.String())
	}

	input := map[string][]string{"hops": {hash.Hex()}}
	if rec := doJSONRequest(t, srv, http.MethodPut, path, input, false); rec.Code != http.StatusUnauthorized {
		t.Fatalf("assignment without admin token: %d", rec.Code)
	}
	assign := func() {
		t.Helper()
		if rec := doJSONRequest(t, srv, http.MethodPut, path, input, true); rec.Code != http.StatusNoContent {
			t.Fatal(rec.Body.String())
		}
	}
	assign()
	if res, err := cp.Router.RouteRequest(name, account, "example.com"); err != nil || res.NodeHash != hash {
		t.Fatalf("assigned route: %+v, %v", res, err)
	}
	if cp.InheritLeaseByPlatformName(name, account, "bob") == nil {
		t.Fatal("manual assignment was inherited")
	}
	for _, hops := range [][]string{nil, {hash.Hex(), hash.Hex()}, {node.Zero.Hex()}} {
		rec := doJSONRequest(t, srv, http.MethodPut, path, map[string][]string{"hops": hops}, true)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid hops %v: %d", hops, rec.Code)
		}
	}
	checkRow(hash.Hex(), 1)
	patch := func(field, value string) {
		t.Helper()
		if rec := doJSONRequest(t, srv, http.MethodPatch, base, map[string]string{field: value}, true); rec.Code != http.StatusOK {
			t.Fatal(rec.Body.String())
		}
	}
	patch("sticky_ttl", "1ns")
	checkRow(hash.Hex(), 1) // Changing the TTL preserves the existing assignment.
	assign()
	time.Sleep(5 * time.Millisecond)
	rows, err := cp.Engine.ListManualAssignments()
	if err != nil || len(rows) != 1 || rows[0].Account != account || !slices.Equal(rows[0].Hops, input["hops"]) || rows[0].ExpiryNs-rows[0].CreatedAtNs != 1 {
		t.Fatalf("saved assignment: %+v, %v", rows, err)
	}
	checkRow("", 1) // Expiry is visible on both reads before a new request or cleaner run.
	if _, err := cp.Router.RouteRequest(name, account, "example.com"); !errors.Is(err, routing.ErrAssignmentRequired) {
		t.Fatalf("expired account: %v", err)
	}
	checkNoSaved := func() {
		t.Helper()
		if rows, err := cp.Engine.ListManualAssignments(); err != nil || len(rows) != 0 {
			t.Fatalf("assignments after revocation: %+v, %v", rows, err)
		}
	}

	if rec := doJSONRequest(t, srv, http.MethodDelete, path, nil, true); rec.Code != http.StatusNoContent {
		t.Fatal(rec.Body.String())
	}
	checkNoSaved()
	patch("sticky_ttl", "0")
	assign()
	patch("allocation_policy", "BALANCED")
	checkNoSaved()
	if res, err := cp.Router.RouteRequest(name, account, "example.com"); err != nil || !res.LeaseCreated || len(res.Hops) != 0 {
		t.Fatalf("fresh automatic lease: %+v, %v", res, err)
	}
	patch("allocation_policy", "MANUAL")
	if rec := doJSONRequest(t, srv, http.MethodGet, path, nil, true); rec.Code != http.StatusNotFound {
		t.Fatalf("previous account survived policy change: %s", rec.Body.String())
	}
	if _, err := cp.Router.RouteRequest(name, account, "example.com"); !errors.Is(err, routing.ErrAssignmentRequired) {
		t.Fatalf("previous lease granted access: %v", err)
	}
	assign()
	if rec := doJSONRequest(t, srv, http.MethodDelete, base, nil, true); rec.Code != http.StatusNoContent {
		t.Fatal(rec.Body.String())
	}
	checkNoSaved()
}

func TestManualLeaseAllowsLocallyUnreachableSecondHop(t *testing.T) {
	srv, cp, _ := newControlPlaneTestServer(t)
	builder, err := outbound.NewSingboxBuilderWithConfig(outbound.SingboxBuilderConfig{DNSUpstreams: []string{"local"}})
	if err != nil {
		t.Fatal(err)
	}
	defer builder.Close()
	cp.OutboundMgr = outbound.NewOutboundManager(cp.Pool, builder)
	defer cp.OutboundMgr.Close()
	cp.Router = routing.NewRouter(routing.RouterConfig{
		Pool:         cp.Pool,
		Authorities:  func() []string { return []string{"cloudflare.com"} },
		P2CWindow:    func() time.Duration { return 10 * time.Minute },
		OnPathRef:    cp.OutboundMgr.AdjustPathRef,
		OnSweepPaths: cp.OutboundMgr.PrunePaths,
	})

	create := doJSONRequest(t, srv, http.MethodPost, "/api/v1/platforms", map[string]any{
		"name":              "manual-chain",
		"allocation_policy": "MANUAL",
		"sticky_ttl":        "0",
		"regex_filters":     []string{"^own/"},
		"region_filters":    []string{"us"},
	}, true)
	if create.Code != http.StatusCreated {
		t.Fatal(create.Body.String())
	}
	platID := decodeJSONMap(t, create)["id"].(string)

	sub := subscription.NewSubscription("sub-own", "own", "", true, false)
	cp.SubMgr.Register(sub)

	hop1Raw := string(nodeRelayHTTPProxy(t))
	hop2Raw := string(nodeRelayHTTPProxy(t))
	const brokenRaw = `{"type":"unsupported_proto","server":"127.0.0.1","server_port":1}`

	addSubNode := func(raw, tag string) node.Hash {
		h := node.HashFromRawOptions([]byte(raw))
		sub.ManagedNodes().StoreNode(h, subscription.ManagedNode{Tags: []string{tag}})
		cp.Pool.AddNodeFromSub(h, []byte(raw), sub.ID)
		cp.OutboundMgr.EnsureNodeOutbound(h)
		return h
	}

	hop1 := addSubNode(hop1Raw, "la-01")
	entry1, _ := cp.Pool.GetEntry(hop1)
	entry1.SetEgressIP(netip.MustParseAddr("50.118.185.229"))
	entry1.SetEgressRegion("us")
	entry1.LatencyTable.Update("cloudflare.com", 182*time.Millisecond, time.Minute)
	cp.Pool.RecordResult(hop1, true)
	cp.Pool.NotifyNodeDirty(hop1)

	// Hop 2 mimics an HTTP landing proxy unreachable from local machine:
	// outbound builds cleanly, but local probes failed -> circuit-open, no egress IP, no latency.
	hop2 := addSubNode(hop2Raw, "http-38.64.83.87:1337")
	for range 3 {
		cp.Pool.RecordResult(hop2, false)
	}

	broken := addSubNode(brokenRaw, "broken")

	// Both hop1 and circuit-open hop2 are included in the manual platform's candidate view.
	candidates := decodeJSONMap(t, doJSONRequest(t, srv, http.MethodGet, "/api/v1/nodes?platform_id="+platID, nil, true))
	if got := int(candidates["total"].(float64)); got != 3 {
		t.Fatalf("manual platform candidates total=%d, want 3", got)
	}

	leasePath := "/api/v1/platforms/" + platID + "/leases/gmail10001"
	if rec := doJSONRequest(t, srv, http.MethodPut, leasePath, map[string][]string{"hops": {broken.Hex()}}, true); rec.Code != http.StatusBadRequest {
		t.Fatalf("unbuildable single hop should fail: got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doJSONRequest(t, srv, http.MethodPut, leasePath, map[string][]string{"hops": {hop1.Hex(), hop2.Hex()}}, true); rec.Code != http.StatusNoContent {
		t.Fatalf("assign [hop1, hop2] failed: got %d (%s)", rec.Code, rec.Body.String())
	}

	res, err := cp.Router.RouteRequest("manual-chain", "gmail10001", "example.com")
	if err != nil || res.NodeHash != hop2 || !res.ChainProxy || !slices.Equal(res.Hops, []node.Hash{hop1, hop2}) {
		t.Fatalf("route [hop1, hop2]: res=%+v err=%v", res, err)
	}
	pathOb, err := cp.OutboundMgr.ResolveHops(res.Hops)
	if err != nil {
		t.Fatalf("ResolveHops: %v", err)
	}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok-via-hop2")
	}))
	defer target.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	httpRes, err := netutil.HTTPGetViaOutbound(ctx, pathOb, target.URL, netutil.OutboundHTTPOptions{RequireStatusOK: true})
	if err != nil || string(httpRes.Body) != "ok-via-hop2" {
		t.Fatalf("chained HTTP GET failed: body=%q err=%v", string(httpRes.Body), err)
	}

	// Re-saving the same hop chain preserves an egress IP previously discovered by lease probe.
	cp.Router.UpdateLeaseEgressIP(platID, "gmail10001", hop2, netip.MustParseAddr("38.64.83.87"))
	if rec := doJSONRequest(t, srv, http.MethodPut, leasePath, map[string][]string{"hops": {hop1.Hex(), hop2.Hex()}}, true); rec.Code != http.StatusNoContent {
		t.Fatalf("re-assign [hop1, hop2] failed: got %d (%s)", rec.Code, rec.Body.String())
	}
	detail := decodeJSONMap(t, doJSONRequest(t, srv, http.MethodGet, leasePath, nil, true))
	if detail["egress_ip"] != "38.64.83.87" {
		t.Fatalf("re-saving same hops wiped probed egress IP: %+v", detail)
	}

	// Switching back to automatic policy immediately narrows the platform view to locally healthy nodes.
	if rec := doJSONRequest(t, srv, http.MethodPatch, "/api/v1/platforms/"+platID, map[string]string{"allocation_policy": "BALANCED"}, true); rec.Code != http.StatusOK {
		t.Fatal(rec.Body.String())
	}
	autoCandidates := decodeJSONMap(t, doJSONRequest(t, srv, http.MethodGet, "/api/v1/nodes?platform_id="+platID, nil, true))
	if got := int(autoCandidates["total"].(float64)); got != 1 {
		t.Fatalf("automatic platform candidates total=%d, want 1", got)
	}
}

