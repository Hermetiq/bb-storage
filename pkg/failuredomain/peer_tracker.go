package failuredomain

import (
	"context"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/program"
	failuredomain_pb "github.com/buildbarn/bb-storage/pkg/proto/failuredomain"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	// RefreshInterval is how often storage servers and clients ask
	// storage servers for their failure domains after the first time.
	RefreshInterval = time.Minute

	// CallTimeout bounds each call a storage server makes to a peer
	// to learn its failure domain.
	CallTimeout = 5 * time.Second
)

var (
	peerTrackerPrometheusMetrics sync.Once

	peerTrackerPeerUnknown = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "failure_domain",
			Name:      "peer_unknown",
			Help:      "1 while this storage server hasn't heard a peer's failure domain.",
		},
		[]string{"peer"},
	)
)

// PeerTracker asks the other storage servers of a sharded storage for
// their failure domains, and remembers the last domain each reported.
// Remembering matters: a peer's domain must still be known while the
// peer is down, so that clients starting meanwhile learn it.
type PeerTracker struct {
	peers   map[string]failuredomain_pb.FailureDomainClient
	clock   clock.Clock
	timeout time.Duration

	lock    sync.Mutex
	domains map[string]string
}

// NewPeerTracker creates a PeerTracker for a set of peers, keyed by
// their shard keys. timeout bounds each call to one peer.
func NewPeerTracker(peers map[string]failuredomain_pb.FailureDomainClient, clock clock.Clock, timeout time.Duration) *PeerTracker {
	peerTrackerPrometheusMetrics.Do(func() {
		prometheus.MustRegister(peerTrackerPeerUnknown)
	})
	for key := range peers {
		peerTrackerPeerUnknown.WithLabelValues(key).Set(1)
	}
	return &PeerTracker{
		peers:   peers,
		clock:   clock,
		timeout: timeout,
		domains: map[string]string{},
	}
}

// Run asks every peer at once, then again every RefreshInterval, until
// the context is cancelled. It can be passed to program.Group.Go().
func (t *PeerTracker) Run(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
	for {
		t.Refresh(ctx)
		timer, timerChannel := t.clock.NewTimer(RefreshInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timerChannel:
		}
	}
}

// Refresh asks every peer for its failure domain in parallel, and
// records the answers. A peer that fails keeps the domain it reported
// last.
func (t *PeerTracker) Refresh(ctx context.Context) {
	var wg sync.WaitGroup
	for key, client := range t.peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctxWithTimeout, cancel := t.clock.NewContextWithTimeout(ctx, t.timeout)
			defer cancel()
			response, err := client.GetFailureDomains(ctxWithTimeout, &emptypb.Empty{})
			if err != nil || response.FailureDomain == "" {
				return
			}
			t.lock.Lock()
			t.domains[key] = response.FailureDomain
			t.lock.Unlock()
			peerTrackerPeerUnknown.WithLabelValues(key).Set(0)
		}()
	}
	wg.Wait()
}

// GetPeerFailureDomains returns the last failure domain every peer
// reported, by shard key. Peers that never answered are absent.
func (t *PeerTracker) GetPeerFailureDomains() map[string]string {
	t.lock.Lock()
	defer t.lock.Unlock()
	domains := make(map[string]string, len(t.domains))
	for key, domain := range t.domains {
		domains[key] = domain
	}
	return domains
}
