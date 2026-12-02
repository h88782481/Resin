package routing

import (
	"runtime"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/scanloop"
	"github.com/puzpuzpuz/xsync/v4"
)

// LeaseCleaner periodically sweeps for expired leases.
type LeaseCleaner struct {
	router      *Router
	stopCh      chan struct{}
	stopOnce    sync.Once
	wg          sync.WaitGroup
	minInterval time.Duration
	jitterRange time.Duration

	// test hook: called at the beginning of each sweep.
	sweepHook func()
}

func NewLeaseCleaner(router *Router) *LeaseCleaner {
	return newLeaseCleanerWithIntervals(router, 13*time.Second, 4*time.Second)
}

func newLeaseCleanerWithIntervals(router *Router, minInterval, jitterRange time.Duration) *LeaseCleaner {
	return &LeaseCleaner{
		router:      router,
		stopCh:      make(chan struct{}),
		minInterval: minInterval,
		jitterRange: jitterRange,
	}
}

func (c *LeaseCleaner) Start() {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		scanloop.Run(c.stopCh, c.minInterval, c.jitterRange, c.sweep)
	}()
}

func (c *LeaseCleaner) Stop() {
	c.stopOnce.Do(func() { close(c.stopCh) })
	c.wg.Wait()
}

func (c *LeaseCleaner) sweep() {
	if c.sweepHook != nil {
		c.sweepHook()
	}

	now := time.Now()
	nowNs := now.UnixNano()

	type platformState struct {
		platID string
		state  *PlatformRoutingState
	}
	states := make([]platformState, 0, c.router.states.Size())
	c.router.states.Range(func(platID string, state *PlatformRoutingState) bool {
		select {
		case <-c.stopCh:
			return false
		default:
		}
		states = append(states, platformState{platID: platID, state: state})
		return true
	})
	if len(states) == 0 {
		c.router.sweepUnusedPaths()
		return
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if workers > len(states) {
		workers = len(states)
	}

	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for _, item := range states {
		select {
		case <-c.stopCh:
			wg.Wait()
			return
		default:
		}

		sem <- struct{}{}
		wg.Add(1)
		go func(platID string, state *PlatformRoutingState) {
			defer wg.Done()
			defer func() { <-sem }()
			c.sweepPlatformState(platID, state, nowNs)
		}(item.platID, item.state)
	}
	wg.Wait()
	c.router.sweepUnusedPaths()
}

func (c *LeaseCleaner) sweepPlatformState(platID string, state *PlatformRoutingState, nowNs int64) {
	state.Leases.Range(func(account string, lease Lease) bool {
		select {
		case <-c.stopCh:
			return false
		default:
		}

		if model.LeaseExpired(lease.ExpiryNs, nowNs) {
			var expiredHops []node.Hash
			var expiredEvent *LeaseEvent
			state.Leases.leases.Compute(account, func(current Lease, loaded bool) (Lease, xsync.ComputeOp) {
				if !loaded || !model.LeaseExpired(current.ExpiryNs, nowNs) {
					return current, xsync.CancelOp
				}
				state.Leases.stats.Dec(current.EgressIP)
				if current.IsManual() {
					expiredHops = current.Hops
					state.Pending.Store(account, PendingManual{
						Hops:       current.Hops,
						LastSeenNs: current.ExpiryNs,
					})
				}
				expiredEvent = &LeaseEvent{
					Type:        LeaseExpire,
					PlatformID:  platID,
					Account:     account,
					NodeHash:    current.NodeHash,
					EgressIP:    current.EgressIP,
					CreatedAtNs: current.CreatedAtNs,
					Manual:      current.IsManual(),
				}
				return current, xsync.DeleteOp
			})
			if len(expiredHops) > 0 {
				c.router.adjustPathRef(expiredHops, -1, false)
			}
			if expiredEvent != nil {
				c.router.emitLeaseEvent(*expiredEvent)
			}
		}
		return true
	})
	c.router.sweepManualPending(platID, state, nowNs, c.stopCh)
}
