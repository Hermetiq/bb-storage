package sharding_test

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/blobstore/sharding"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeFailureDomainSource is a storage pod's FailureDomain service.
type fakeFailureDomainSource struct {
	mu    sync.Mutex
	own   string
	peers map[string]string
	err   error
}

func (s *fakeFailureDomainSource) GetFailureDomains(ctx context.Context) (string, map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return "", nil, s.err
	}
	return s.own, s.peers, nil
}

func (s *fakeFailureDomainSource) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// newFakePods returns n sources for pods in two zones, each reporting
// its own domain and every other pod's.
func newFakePods(n int) []*fakeFailureDomainSource {
	domains := twoZones(n)
	sources := make([]*fakeFailureDomainSource, 0, n)
	for i := 0; i < n; i++ {
		peers := map[string]string{}
		for j := 0; j < n; j++ {
			if j != i {
				peers[newShards(n)[j].Key] = domains[j]
			}
		}
		sources = append(sources, &fakeFailureDomainSource{own: domains[i], peers: peers})
	}
	return sources
}

func newDiscovery(t *testing.T, pods []*fakeFailureDomainSource) (*sharding.FailureDomainDiscovery, sharding.ReplicaSelector) {
	shards := newShards(len(pods))
	selector, err := sharding.NewRendezvousReplicaSelector(shards, make([]string, len(pods)))
	require.NoError(t, err)
	keys := make([]string, 0, len(pods))
	sources := make([]sharding.FailureDomainSource, 0, len(pods))
	for i, pod := range pods {
		keys = append(keys, shards[i].Key)
		sources = append(sources, pod)
	}
	return sharding.NewFailureDomainDiscovery(keys, sources, selector, &fakeClock{}, 5*time.Second, "test"), selector
}

// requireSamePlacement checks that two selectors give every item the
// same homes.
func requireSamePlacement(t *testing.T, expected, actual sharding.ReplicaSelector) {
	r := rand.New(rand.NewSource(10))
	for i := 0; i < 20000; i++ {
		hash := r.Uint64()
		first, second := expected.GetHomes(hash)
		first2, second2 := actual.GetHomes(hash)
		require.Equal(t, first, first2)
		require.Equal(t, second, second2)
	}
}

func TestFailureDomainDiscoveryLearnsDomains(t *testing.T) {
	pods := newFakePods(12)
	discovery, selector := newDiscovery(t, pods)
	discovery.Refresh(context.Background())

	known, err := sharding.NewRendezvousReplicaSelector(newShards(12), twoZones(12))
	require.NoError(t, err)
	requireSamePlacement(t, known, selector)
}

func TestFailureDomainDiscoveryFreshClientWithOnePodDown(t *testing.T) {
	// A client that starts while a pod is down can't ask that pod.
	// It learns the pod's domain from the live pods' reports, and
	// places items exactly as a client that started earlier. Without
	// peer reports it would treat the pod as a domain of its own and
	// miss about 3.8% of items stored on both homes.
	known, err := sharding.NewRendezvousReplicaSelector(newShards(12), twoZones(12))
	require.NoError(t, err)
	for down := 0; down < 12; down++ {
		pods := newFakePods(12)
		pods[down].setErr(status.Error(codes.Unavailable, "Pod is stopped"))
		discovery, selector := newDiscovery(t, pods)
		discovery.Refresh(context.Background())
		requireSamePlacement(t, known, selector)
	}
}

func TestFailureDomainDiscoveryRemembersOwnAnswer(t *testing.T) {
	// A pod that answered before keeps its domain while it is down,
	// even if no peer reports it.
	pods := newFakePods(4)
	for _, pod := range pods {
		pod.peers = nil
	}
	discovery, selector := newDiscovery(t, pods)
	discovery.Refresh(context.Background())
	pods[0].setErr(status.Error(codes.Unavailable, "Pod is stopped"))
	discovery.Refresh(context.Background())

	known, err := sharding.NewRendezvousReplicaSelector(newShards(4), twoZones(4))
	require.NoError(t, err)
	requireSamePlacement(t, known, selector)
}

func TestFailureDomainDiscoveryUnknownPodIsDomainOfItsOwn(t *testing.T) {
	// Pods on a stock image answer Unimplemented and nobody reports
	// them: every pod is a domain of its own, which gives the top two
	// scores.
	pods := newFakePods(4)
	for _, pod := range pods {
		pod.setErr(status.Error(codes.Unimplemented, "Unknown service"))
	}
	discovery, selector := newDiscovery(t, pods)
	discovery.Refresh(context.Background())

	unknown, err := sharding.NewRendezvousReplicaSelector(newShards(4), make([]string, 4))
	require.NoError(t, err)
	requireSamePlacement(t, unknown, selector)
}

func TestFailureDomainDiscoveryOwnAnswerWins(t *testing.T) {
	// Peers' reports only fill in for pods that haven't answered.
	pods := newFakePods(4)
	for _, pod := range pods {
		for key := range pod.peers {
			pod.peers[key] = "stale"
		}
	}
	discovery, selector := newDiscovery(t, pods)
	discovery.Refresh(context.Background())

	known, err := sharding.NewRendezvousReplicaSelector(newShards(4), twoZones(4))
	require.NoError(t, err)
	requireSamePlacement(t, known, selector)
}

func TestFailureDomainDiscoveryWaitReady(t *testing.T) {
	pods := newFakePods(4)
	discovery, _ := newDiscovery(t, pods)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.Equal(t, codes.Canceled, status.Code(discovery.WaitReady(ctx)))

	runCtx, stop := context.WithCancel(context.Background())
	defer stop()
	go discovery.Run(runCtx, nil, nil)
	require.NoError(t, discovery.WaitReady(context.Background()))
}

func TestExpectedShares(t *testing.T) {
	selector, err := sharding.NewRendezvousReplicaSelector(newShards(12), twoZones(12))
	require.NoError(t, err)
	for index, share := range sharding.ExpectedShares(selector, 12) {
		require.InDelta(t, 1.0/6, share, 0.02, "shard %d", index)
	}
}
