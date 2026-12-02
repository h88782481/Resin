package routing

import "github.com/puzpuzpuz/xsync/v4"

// PlatformRoutingState encapsulates the routing state for a single platform.
// This struct is stored in the Router's state map.
type PlatformRoutingState struct {
	Leases      *LeaseTable
	IPLoadStats *IPLoadStats
	Manual      *xsync.Map[string, ManualAccount]
}

// NewPlatformRoutingState creates a new state instance.
func NewPlatformRoutingState() *PlatformRoutingState {
	stats := NewIPLoadStats()
	return &PlatformRoutingState{
		Leases:      NewLeaseTable(stats),
		IPLoadStats: stats,
		Manual:      xsync.NewMap[string, ManualAccount](),
	}
}
