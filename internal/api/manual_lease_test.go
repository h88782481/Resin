package api

import (
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"testing"
	"time"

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
	if res, err := cp.Router.RouteRequest(name, account, "example.com"); err != nil || !res.LeaseCreated || res.Outbound != nil {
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
