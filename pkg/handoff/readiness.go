package handoff

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/program"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	// ReadyAfterServing is how long a storage server serves calls
	// before it may report itself ready, so that every client has
	// reconnected to it before the next storage server of a rolling
	// restart is stopped.
	//
	// A client may have started connecting to the server's previous
	// address just before the server moved. If nothing answers there,
	// it gives up after bb_grpc.MinimumConnectTimeout, and only then
	// waits out its backoff of bb_grpc.MaximumReconnectBackoff, to
	// which gRPC adds up to 20%: 32 seconds in all.
	ReadyAfterServing = 40 * time.Second
	// CallTimeout bounds each CountHints() call.
	CallTimeout = 5 * time.Second

	readinessPollInterval = time.Second
)

var (
	readinessCheckerPrometheusMetrics sync.Once

	readinessCheckerCatchingUp = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "handoff",
			Name:      "catching_up",
			Help:      "1 while this storage server waits for its peers' hints before reporting itself ready.",
		},
	)
)

// ReadinessChecker decides when a storage server that starts may
// report itself ready: once it has served calls for ReadyAfterServing,
// and every peer that answers holds no hints for it. A peer that
// doesn't answer, or doesn't implement the Handoff service, doesn't
// hold it back.
//
// Once ready, the server stays ready. The check exists so that a
// rolling restart, which waits for each restarted pod to be ready,
// never stops a pod while another pod still lacks items that only the
// stopping pod has.
type ReadinessChecker struct {
	self  string
	peers map[string]handoff_pb.HandoffClient
	clock clock.Clock
	ready atomic.Bool
}

// NewReadinessChecker creates a ReadinessChecker for the storage server
// with shard key self.
func NewReadinessChecker(self string, peers map[string]handoff_pb.HandoffClient, clock clock.Clock) *ReadinessChecker {
	readinessCheckerPrometheusMetrics.Do(func() {
		prometheus.MustRegister(readinessCheckerCatchingUp)
	})
	return &ReadinessChecker{
		self:  self,
		peers: peers,
		clock: clock,
	}
}

// IsReady returns whether the storage server may report itself ready.
func (rc *ReadinessChecker) IsReady() bool {
	return rc.ready.Load()
}

// Run waits ReadyAfterServing, and then asks the peers how many hints
// they hold for this server until none does. Start it once the
// server's gRPC servers serve calls.
func (rc *ReadinessChecker) Run(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
	readinessCheckerCatchingUp.Set(1)
	timer, timerChannel := rc.clock.NewTimer(ReadyAfterServing)
	select {
	case <-ctx.Done():
		timer.Stop()
		return nil
	case <-timerChannel:
	}

	for !rc.peersHoldNoHints(ctx) {
		timer, timerChannel := rc.clock.NewTimer(readinessPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timerChannel:
		}
	}
	rc.ready.Store(true)
	readinessCheckerCatchingUp.Set(0)
	return nil
}

func (rc *ReadinessChecker) peersHoldNoHints(ctx context.Context) bool {
	var wg sync.WaitGroup
	var holding atomic.Bool
	for _, peer := range rc.peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctxWithTimeout, cancel := rc.clock.NewContextWithTimeout(ctx, CallTimeout)
			defer cancel()
			response, err := peer.CountHints(ctxWithTimeout, &handoff_pb.CountHintsRequest{
				TargetShardKey: rc.self,
			})
			if err == nil && response.Hints > 0 {
				holding.Store(true)
			}
		}()
	}
	wg.Wait()
	return ctx.Err() == nil && !holding.Load()
}
