package routing

import (
	"github.com/Resinat/Resin/internal/node"
	"github.com/puzpuzpuz/xsync/v4"
)

// PendingManual holds an unassigned or expired manual account waiting for administrator assignment.
type PendingManual struct {
	Hops       []node.Hash
	LastSeenNs int64
}

// PlatformRoutingState encapsulates the routing state for a single platform.
// This struct is stored in the Router's state map.
type PlatformRoutingState struct {
	Leases      *LeaseTable
	IPLoadStats *IPLoadStats
	Pending     *xsync.Map[string, PendingManual]
}

// NewPlatformRoutingState creates a new state instance.
func NewPlatformRoutingState() *PlatformRoutingState {
	stats := NewIPLoadStats()
	return &PlatformRoutingState{
		Leases:      NewLeaseTable(stats),
		IPLoadStats: stats,
		Pending:     xsync.NewMap[string, PendingManual](),
	}
}
