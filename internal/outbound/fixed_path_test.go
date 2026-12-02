package outbound

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
)

func TestFixedPathReusesFirstHopAndCachesOutbound(t *testing.T) {
	b := newTestSingboxBuilder(t)
	defer b.Close()

	pool := new(mockPool)
	mgr := NewOutboundManager(pool, b)
	defer mgr.Close()

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer target.Close()

	var nodes []*node.NodeEntry
	var hops []node.Hash
	var proxies []*chainHTTPProxy
	for range 3 {
		p := newChainHTTPProxy(t)
		raw := p.raw(t)
		proxies = append(proxies, p)
		entry := &node.NodeEntry{Hash: node.HashFromRawOptions(raw), RawOptions: raw}
		pool.addEntry(entry)
		mgr.EnsureNodeOutbound(entry.Hash)
		nodes = append(nodes, entry)
		hops = append(hops, entry.Hash)
	}

	pathKey := node.PathHash(hops)
	finish, err := mgr.PreparePath(nodes)
	if err != nil {
		t.Fatal(err)
	}
	finish(true)
	ob1, err := mgr.ResolvePath(nodes)
	if err != nil {
		t.Fatal(err)
	}
	ob2, err := mgr.ResolvePath(nodes)
	if err != nil {
		t.Fatal(err)
	}
	hash1 := ob1.(interface{ TransportHash() node.Hash }).TransportHash()
	chained := ob1.(interface{ ChainProxy() bool }).ChainProxy()
	if hash1 != pathKey || !chained || ob1 != ob2 {
		t.Fatal("ResolvePath did not reuse cached path outbound or expose path capabilities")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := netutil.HTTPGetViaOutbound(ctx, ob1, target.URL, netutil.OutboundHTTPOptions{})
	if err != nil || string(res.Body) != "ok" {
		t.Fatalf("fixed path: %q, %v", res.Body, err)
	}
	if res.Relay.Hash != hops[1] || res.Relay.Version != 0 {
		t.Fatalf("unexpected fixed path relay metadata: %+v, want hash=%v version=0", res.Relay, hops[1])
	}
	for i, p := range proxies {
		want := target.Listener.Addr().String()
		if i+1 < len(proxies) {
			want = proxies[i+1].server.Listener.Addr().String()
		}
		if _, ok := p.targets.Load(want); !ok || p.hits.Load() != 1 {
			t.Fatalf("hop %d did not connect exactly once to %s", i+1, want)
		}
	}

	// Replacing the first hop's pooled outbound invalidates the cached fixedPath even at version 0.
	prevFirst := nodes[0].Outbound.Swap(nil)
	if prevFirst != nil {
		closeOutbound(*prevFirst)
	}
	mgr.EnsureNodeOutbound(nodes[0].Hash)
	obRebuiltFirst, err := mgr.ResolvePath(nodes)
	if err != nil || obRebuiltFirst == ob1 {
		t.Fatalf("expected fixedPath rebuild after first-hop replacement: ob=%v err=%v", obRebuiltFirst, err)
	}

	var evicted node.Hash
	active := true
	mgr.SetPathActiveChecker(func(h node.Hash) bool { return active && h == pathKey })
	mgr.SetOnPathEvicted(func(h node.Hash) { evicted = h })
	mgr.PrunePaths()
	if !evicted.IsZero() {
		t.Fatal("pruning with path still active evicted the path")
	}

	active = false
	mgr.PrunePaths()
	if evicted != hash1 {
		t.Fatalf("evicted=%v, want %v", evicted, hash1)
	}
	if !nodes[0].HasOutbound() {
		t.Fatal("pruning fixed path closed the pooled first-hop outbound")
	}

	active = true
	ob3, err := mgr.ResolvePath(nodes)
	if err != nil {
		t.Fatal(err)
	}
	vPrev := obRebuiltFirst.(interface{ RoutingVersion() uint64 }).RoutingVersion()
	v3 := ob3.(interface{ RoutingVersion() uint64 }).RoutingVersion()
	if ob3 == obRebuiltFirst || v3 <= vPrev {
		t.Fatalf("rebuilt path did not advance version: vPrev=%d v3=%d", vPrev, v3)
	}
}

func TestValidatePathRejectsIncompatibleUpstreamNetwork(t *testing.T) {
	b := newTestSingboxBuilder(t)
	defer b.Close()

	pool := new(mockPool)
	mgr := NewOutboundManager(pool, b)
	defer mgr.Close()

	hop1 := newTestEntry(`{"type":"http","server":"127.0.0.1","server_port":8080}`)
	hop2 := newTestEntry(`{"type":"hysteria2","server":"127.0.0.1","server_port":8443,"password":"p","tls":{"enabled":true,"insecure":true}}`)
	pool.addEntry(hop1)
	pool.addEntry(hop2)

	_, err := mgr.PreparePath([]*node.NodeEntry{hop1, hop2})
	if err == nil || !strings.Contains(err.Error(), "cannot forward udp") {
		t.Fatalf("expected UDP incompatibility error, got: %v", err)
	}
}

func TestPruneDuringFixedPathBuild(t *testing.T) {
	pool := new(mockPool)
	entry := newTestEntry(`{"type":"http"}`)
	entry.UpdateRoutingRole(node.RoleChain)
	pool.addEntry(entry)
	builder := newBlockingClosableBuilder()
	mgr := NewOutboundManager(pool, builder)
	defer mgr.Close()
	active := true
	mgr.SetPathActiveChecker(func(node.Hash) bool { return active })

	done := make(chan error, 1)
	go func() {
		_, err := mgr.ResolvePath([]*node.NodeEntry{entry})
		done <- err
	}()
	<-builder.started
	active = false
	mgr.PrunePaths()
	close(builder.release)
	if err := <-done; err != ErrOutboundNotReady || !builder.firstBuilt(t).closed.Load() {
		t.Fatalf("stale path was published after prune: %v", err)
	}

	// An active path building concurrently with PrunePaths for other accounts must succeed.
	builder2 := newBlockingClosableBuilder()
	mgr2 := NewOutboundManager(pool, builder2)
	defer mgr2.Close()
	pathKey := node.PathHash([]node.Hash{entry.Hash})
	mgr2.SetPathActiveChecker(func(h node.Hash) bool { return h == pathKey })
	done2 := make(chan error, 1)
	go func() {
		_, err := mgr2.ResolvePath([]*node.NodeEntry{entry})
		done2 <- err
	}()
	<-builder2.started
	mgr2.PrunePaths()
	close(builder2.release)
	if err := <-done2; err != nil || builder2.firstBuilt(t).closed.Load() {
		t.Fatalf("active path build was aborted by unrelated prune: %v", err)
	}
}
