package sharding_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore/sharding"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errPodStopped = status.Error(codes.Unavailable, "Pod is stopped")

// fireAll fires every timer that exists. Unlike fireTimer, it doesn't
// require that there is one.
func (c *fakeClock) fireAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, timer := range c.timers {
		select {
		case timer <- time.Unix(1000, 0):
		default:
		}
	}
}

// requireStillRunning lets a call reach the point where it waits, fires
// all timers, and requires that the call keeps waiting.
func requireStillRunning(t *testing.T, s *replicatedSetup, done <-chan error) {
	t.Helper()
	for i := 0; i < 5; i++ {
		select {
		case err := <-done:
			t.Fatalf("Call returned while the only home that can answer was still working: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
		s.clock.fireAll()
	}
}

// digestHomedOn returns a digest whose homes are the two given pods.
func (s *replicatedSetup) digestHomedOn(t *testing.T, a, b int) digest.Digest {
	t.Helper()
	for i := 0; i < 10000; i++ {
		d := newTestDigest(fmt.Sprintf("homed %d", i))
		first, second := s.selector.GetHomes(binary.BigEndian.Uint64(d.GetHashBytes()[:8]))
		if (first == a && second == b) || (first == b && second == a) {
			return d
		}
	}
	t.Fatal("No digest has these homes")
	return digest.BadDigest
}

// attempts returns how many attempts on a pod ended with a result.
func attempts(t *testing.T, backend, result string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "buildbarn_blobstore_sharding_attempts_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["storage_type"] == "test" && labels["backend"] == backend && labels["result"] == result {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestReplicatedShardingWaitsForTheOnlyLiveHome(t *testing.T) {
	// One home is stopped, as during a rolling restart, and the other
	// is slow. Nothing else can answer, so the timeout must not turn
	// the slow answer into a failure.
	ctx := context.Background()

	t.Run("FindMissing", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		// Pods 0 and 2 hold the first digest. Pods 1 and 3 hold
		// the second, and both answer at once.
		onSlowHome, onHealthyHomes := s.digestHomedOn(t, 0, 2), s.digestHomedOn(t, 1, 3)
		block := make(chan struct{})
		s.pods[0].set(func(p *fakePod) { p.err = errPodStopped })
		s.pods[2].set(func(p *fakePod) {
			p.block = block
			p.items[onSlowHome] = []byte("value")
		})

		done := make(chan error, 1)
		var missing digest.Set
		go func() {
			var err error
			missing, err = ba.FindMissing(ctx, digest.NewSetBuilder(2).Add(onSlowHome).Add(onHealthyHomes).Build())
			done <- err
		}()
		requireStillRunning(t, s, done)
		close(block)
		require.NoError(t, <-done)
		require.Equal(t, onHealthyHomes.ToSingletonSet(), missing)
	})

	t.Run("GetFromBothHomes", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{ReadBothHomes: true})
		d := s.digestHomedOn(t, 0, 2)
		block := make(chan struct{})
		s.pods[0].set(func(p *fakePod) { p.err = errPodStopped })
		s.pods[2].set(func(p *fakePod) {
			p.block = block
			p.items[d] = []byte("value")
		})

		done := make(chan error, 1)
		var value []byte
		go func() {
			var err error
			value, err = ba.Get(ctx, d)
			done <- err
		}()
		requireStillRunning(t, s, done)
		close(block)
		require.NoError(t, <-done)
		require.Equal(t, []byte("value"), value)
	})
}

func TestReplicatedShardingGetGivesUpAfterNotFound(t *testing.T) {
	// One home lacks the item, and the other hangs. As for FindMissing()
	// and reads from both homes, the item is missing once the hung home
	// has had backendTimeout to say otherwise.
	ctx := context.Background()
	d := newTestDigest("not found and hung")
	start := func(s *replicatedSetup, hung, lacking *fakePod) (chan struct{}, <-chan error) {
		block := make(chan struct{})
		hung.set(func(p *fakePod) { p.block = block })
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		done := make(chan error, 1)
		go func() {
			_, err := ba.Get(ctx, d)
			done <- err
		}()
		return block, done
	}
	requireNotFound := func(t *testing.T, done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			require.Equal(t, codes.NotFound, status.Code(err))
		case <-time.After(2 * time.Second):
			t.Fatal("Get kept waiting for the hung home")
		}
	}

	t.Run("OtherHomeHangs", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		preferred, other := s.homes(d)
		_, done := start(s, other, preferred)
		// The first timer is for the preferred home, which has
		// answered. The second gives up on the other home.
		s.clock.fireTimer(t, 2)
		requireNotFound(t, done)
	})

	t.Run("PreferredHomeHangs", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		preferred, other := s.homes(d)
		_, done := start(s, preferred, other)
		s.clock.fireTimer(t, 1)
		s.clock.fireTimer(t, 2)
		requireNotFound(t, done)
	})

	t.Run("SlowHomeAnswersInTime", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		preferred, other := s.homes(d)
		other.set(func(p *fakePod) { p.items[d] = []byte("value") })
		block, done := start(s, other, preferred)
		require.Eventually(t, func() bool { return other.callCount() == 1 }, 5*time.Second, time.Millisecond)
		close(block)
		require.NoError(t, <-done)
	})

	t.Run("OnlyLiveHomeIsWaitedFor", func(t *testing.T) {
		// The preferred home failed instead of lacking the item, so
		// only the slow home can answer.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = errPodStopped })
		other.set(func(p *fakePod) { p.items[d] = []byte("value") })
		block, done := start(s, other, preferred)
		requireStillRunning(t, s, done)
		close(block)
		require.NoError(t, <-done)
	})
}

func TestReplicatedShardingFindMissingGivesUpWhenWaitingCantHelp(t *testing.T) {
	// Both homes of one digest are stopped, so the call fails whatever
	// the slow pod says. The slow pod's own digest has been answered by
	// its other home. Waiting for it gains nothing.
	s := newReplicatedSetup(t, fourPodsInTwoZones)
	ba := s.newClient(t, sharding.ReplicationPolicy{})
	unresolved, answered := s.digestHomedOn(t, 0, 2), s.digestHomedOn(t, 1, 3)
	s.pods[0].set(func(p *fakePod) { p.err = errPodStopped })
	s.pods[2].set(func(p *fakePod) { p.err = errPodStopped })
	block := make(chan struct{})
	defer close(block)
	s.pods[1].set(func(p *fakePod) { p.block = block })

	done := make(chan error, 1)
	go func() {
		_, err := ba.FindMissing(context.Background(), digest.NewSetBuilder(2).Add(unresolved).Add(answered).Build())
		done <- err
	}()
	s.clock.fireTimer(t, 1)
	select {
	case err := <-done:
		require.Equal(t, codes.Unavailable, status.Code(err))
	case <-time.After(5 * time.Second):
		t.Fatal("FindMissing kept waiting")
	}
}

func TestReplicatedShardingCountsEachAttemptOnce(t *testing.T) {
	// Pod 0 hangs, and pod 2 answers. The attempt on pod 0 must count
	// as a timeout, and as nothing else: that is how a hung pod shows.
	ctx := context.Background()
	for name, call := range map[string]func(t *testing.T, s *replicatedSetup, d digest.Digest){
		"GetFromOneHome": func(t *testing.T, s *replicatedSetup, d digest.Digest) {
			_, err := s.newClient(t, sharding.ReplicationPolicy{}).Get(ctx, d)
			require.NoError(t, err)
		},
		"GetNotFound": func(t *testing.T, s *replicatedSetup, d digest.Digest) {
			s.pods[2].set(func(p *fakePod) { delete(p.items, d) })
			_, err := s.newClient(t, sharding.ReplicationPolicy{}).Get(ctx, d)
			require.Equal(t, codes.NotFound, status.Code(err))
		},
		"GetFromBothHomes": func(t *testing.T, s *replicatedSetup, d digest.Digest) {
			_, err := s.newClient(t, sharding.ReplicationPolicy{ReadBothHomes: true}).Get(ctx, d)
			require.NoError(t, err)
		},
		"Put": func(t *testing.T, s *replicatedSetup, d digest.Digest) {
			require.NoError(t, s.newClient(t, sharding.ReplicationPolicy{}).Put(ctx, d, []byte("value")))
		},
		"FindMissing": func(t *testing.T, s *replicatedSetup, d digest.Digest) {
			_, err := s.newClient(t, sharding.ReplicationPolicy{}).FindMissing(ctx, d.ToSingletonSet())
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newReplicatedSetup(t, fourPodsInTwoZones)
			// The digest's preferred home is pod 0, so that a
			// Get() from one home starts there.
			var d digest.Digest
			for i := 0; ; i++ {
				d = newTestDigest(fmt.Sprintf("attempts %d", i))
				if preferred, other := s.homes(d); preferred == s.pods[0] && other == s.pods[2] {
					break
				}
			}
			s.pods[0].set(func(p *fakePod) { p.block = make(chan struct{}) })
			s.pods[2].set(func(p *fakePod) { p.items[d] = []byte("value") })
			timeoutsBefore, cancelledBefore := attempts(t, "0", "timeout"), attempts(t, "0", "cancelled")

			done := make(chan struct{})
			go func() {
				defer close(done)
				call(t, s, d)
			}()
			s.clock.fireTimer(t, 1)
			if name == "GetNotFound" {
				// The second timer gives up on the hung home.
				s.clock.fireTimer(t, 2)
			}
			<-done
			// The attempt ends shortly after the call does.
			require.Eventually(t, func() bool {
				return attempts(t, "0", "timeout")+attempts(t, "0", "cancelled") > timeoutsBefore+cancelledBefore
			}, 5*time.Second, time.Millisecond)
			time.Sleep(20 * time.Millisecond)
			require.Equal(t, timeoutsBefore+1, attempts(t, "0", "timeout"), "timeout")
			require.Equal(t, cancelledBefore, attempts(t, "0", "cancelled"), "cancelled")
		})
	}
}

func TestReplicatedShardingCancelledCallerIsNotATimeout(t *testing.T) {
	s := newReplicatedSetup(t, fourPodsInTwoZones)
	ba := s.newClient(t, sharding.ReplicationPolicy{})
	d := s.digestHomedOn(t, 0, 2)
	for _, pod := range s.pods {
		pod.set(func(p *fakePod) { p.block = make(chan struct{}) })
	}
	count := func(result string) float64 { return attempts(t, "0", result) + attempts(t, "2", result) }
	timeoutsBefore, cancelledBefore := count("timeout"), count("cancelled")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := ba.Get(ctx, d)
		done <- err
	}()
	s.clock.fireTimer(t, 1)
	require.Eventually(t, func() bool { return s.pods[0].callCount()+s.pods[2].callCount() == 2 }, 5*time.Second, time.Millisecond)
	cancel()
	require.Equal(t, codes.Canceled, status.Code(<-done))
	require.Eventually(t, func() bool { return count("cancelled") == cancelledBefore+2 }, 5*time.Second, time.Millisecond)
	require.Equal(t, timeoutsBefore, count("timeout"))
}

func TestReplicatedShardingGetCapabilitiesTimeout(t *testing.T) {
	type result struct {
		capabilities *remoteexecution.ServerCapabilities
		err          error
	}
	start := func(s *replicatedSetup) <-chan result {
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		done := make(chan result, 1)
		go func() {
			capabilities, err := ba.GetCapabilities(context.Background(), digest.EmptyInstanceName)
			done <- result{capabilities: capabilities, err: err}
		}()
		return done
	}

	t.Run("HungShardIsHedged", func(t *testing.T) {
		// A fresh client asks the shard that its first round picks.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		s.pods[s.selector.GetShard(1)].set(func(p *fakePod) { p.block = make(chan struct{}) })
		done := start(s)
		s.clock.fireTimer(t, 1)
		select {
		case r := <-done:
			require.NoError(t, r.err)
			require.NotNil(t, r.capabilities)
		case <-time.After(2 * time.Second):
			t.Fatal("GetCapabilities waited for the hung shard")
		}
	})

	t.Run("SlowShardsAreWaitedFor", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		block := make(chan struct{})
		for _, pod := range s.pods {
			pod.set(func(p *fakePod) { p.block = block })
		}
		done := start(s)
		s.clock.fireTimer(t, 1)
		select {
		case <-done:
			t.Fatal("GetCapabilities returned while both shards were still working")
		case <-time.After(50 * time.Millisecond):
		}
		close(block)
		require.NoError(t, (<-done).err)
	})
}
