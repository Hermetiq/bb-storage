package sharding_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/sharding"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakePod is an in-memory storage pod. Setting err makes every call
// fail, as a stopped pod does. Setting block makes calls wait until it
// is closed or the call's context ends, as a hung pod does.
type fakePod struct {
	mu               sync.Mutex
	items            map[digest.Digest][]byte
	err              error
	findMissingErr   error
	block            chan struct{}
	calls            int
	findMissingCalls int
}

func newFakePod() *fakePod {
	return &fakePod{items: map[digest.Digest][]byte{}}
}

func (p *fakePod) enter(ctx context.Context) error {
	p.mu.Lock()
	p.calls++
	block, err := p.block, p.err
	p.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return util.StatusFromContext(ctx)
		}
	}
	return err
}

func (p *fakePod) set(f func(p *fakePod)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	f(p)
}

func (p *fakePod) has(d digest.Digest) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.items[d]
	return ok
}

func (p *fakePod) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func (p *fakePod) Get(ctx context.Context, d digest.Digest) ([]byte, error) {
	if err := p.enter(ctx); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if value, ok := p.items[d]; ok {
		return value, nil
	}
	return nil, status.Error(codes.NotFound, "Object not found")
}

func (p *fakePod) Put(ctx context.Context, d digest.Digest, value []byte) error {
	if err := p.enter(ctx); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.items[d] = value
	return nil
}

func (p *fakePod) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	p.mu.Lock()
	p.findMissingCalls++
	findMissingErr := p.findMissingErr
	p.mu.Unlock()
	if err := p.enter(ctx); err != nil {
		return digest.EmptySet, err
	}
	if findMissingErr != nil {
		return digest.EmptySet, findMissingErr
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	missing := digest.NewSetBuilder(0)
	for _, d := range digests.Items() {
		if _, ok := p.items[d]; !ok {
			missing.Add(d)
		}
	}
	return missing.Build(), nil
}

func (p *fakePod) Prefetch(ctx context.Context, digests digest.Set) error {
	return nil
}

func (p *fakePod) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	if err := p.enter(ctx); err != nil {
		return nil, err
	}
	return &remoteexecution.ServerCapabilities{}, nil
}

// fakeClock hands out timers that only fire when the test says so.
type fakeClock struct {
	mu     sync.Mutex
	timers []chan time.Time
}

type fakeTimer struct{}

func (fakeTimer) Stop() bool { return true }

func (c *fakeClock) Now() time.Time { return time.Unix(1000, 0) }

func (c *fakeClock) NewContextWithTimeout(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithCancel(parent)
}

func (c *fakeClock) NewTimer(d time.Duration) (clock.Timer, <-chan time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.timers = append(c.timers, ch)
	return fakeTimer{}, ch
}

func (c *fakeClock) NewTicker(d time.Duration) (clock.Ticker, <-chan time.Time) {
	panic("not used")
}

// fireTimer waits for the n-th timer (counting from 1) to exist, and
// fires it.
func (c *fakeClock) fireTimer(t *testing.T, n int) {
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.timers) >= n
	}, 5*time.Second, time.Millisecond)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.timers[n-1] <- time.Unix(1000, 0)
}

type replicatedSetup struct {
	pods     []*fakePod
	domains  []string
	selector sharding.ReplicaSelector
	clock    *fakeClock
}

func newReplicatedSetup(t *testing.T, domains []string) *replicatedSetup {
	pods := make([]*fakePod, 0, len(domains))
	for range domains {
		pods = append(pods, newFakePod())
	}
	selector, err := sharding.NewRendezvousReplicaSelector(newShards(len(domains)), domains)
	require.NoError(t, err)
	return &replicatedSetup{pods: pods, domains: domains, selector: selector, clock: &fakeClock{}}
}

// newClient creates a fresh client over the same pods, with its own
// selector built from the same configuration, as a process that has
// just started would.
func (s *replicatedSetup) newClient(t *testing.T, policy sharding.ReplicationPolicy) blobstore.BlobAccess[[]byte] {
	return s.newClientWithHandoff(t, policy, nil, nil)
}

func (s *replicatedSetup) backends() []sharding.ShardBackend[[]byte] {
	backends := make([]sharding.ShardBackend[[]byte], 0, len(s.pods))
	for index, pod := range s.pods {
		backends = append(backends, sharding.ShardBackend[[]byte]{Backend: pod, Key: fmt.Sprintf("%d", index)})
	}
	return backends
}

// newClientWithHandoff creates a fresh client that asks hintSenders to
// hold hints after degraded writes, and tells repairer about gaps.
func (s *replicatedSetup) newClientWithHandoff(t *testing.T, policy sharding.ReplicationPolicy, hintSenders []sharding.HintSender, repairer sharding.Repairer) blobstore.BlobAccess[[]byte] {
	selector, err := sharding.NewRendezvousReplicaSelector(newShards(len(s.pods)), s.domains)
	require.NoError(t, err)
	return sharding.NewReplicatedShardingBlobAccess(s.backends(), selector, policy, s.clock, 5*time.Second, hintSenders, repairer, "test")
}

// homes returns a digest's preferred and other home, computed the
// same way the blob access does.
func (s *replicatedSetup) homes(d digest.Digest) (*fakePod, *fakePod) {
	hb := d.GetHashBytes()
	first, second := s.selector.GetHomes(binary.BigEndian.Uint64(hb[:8]))
	if binary.BigEndian.Uint64(hb[8:16])&1 != 0 {
		first, second = second, first
	}
	return s.pods[first], s.pods[second]
}

func newTestDigest(name string) digest.Digest {
	h := sha256.Sum256([]byte(name))
	return digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, hex.EncodeToString(h[:]), int64(len(name)))
}

var fourPodsInTwoZones = []string{"a", "a", "b", "b"}

func TestReplicatedShardingPut(t *testing.T) {
	ctx := context.Background()
	d := newTestDigest("put")

	t.Run("BothHomes", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		require.NoError(t, ba.Put(ctx, d, []byte("put")))
		preferred, other := s.homes(d)
		require.True(t, preferred.has(d))
		require.True(t, other.has(d))
		stored := 0
		for _, pod := range s.pods {
			if pod.has(d) {
				stored++
			}
		}
		require.Equal(t, 2, stored)
	})

	t.Run("OneHomeDown", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = status.Error(codes.Unavailable, "Pod is stopped") })
		require.NoError(t, ba.Put(ctx, d, []byte("put")))
		require.True(t, other.has(d))
	})

	t.Run("BothHomesDown", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = status.Error(codes.Unavailable, "Pod is stopped") })
		other.set(func(p *fakePod) { p.err = status.Error(codes.Internal, "Disk on fire") })
		err := ba.Put(ctx, d, []byte("put"))
		require.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("NonInfrastructureErrorIsReturned", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = status.Error(codes.Unavailable, "Pod is stopped") })
		other.set(func(p *fakePod) { p.err = status.Error(codes.PermissionDenied, "Not allowed") })
		err := ba.Put(ctx, d, []byte("put"))
		testutil.RequireEqualStatus(t, status.Error(codes.PermissionDenied, "Shard "+keyOf(s, other)+": Not allowed"), err)
	})

	t.Run("SlowHomeIsGivenUpOnAfterTheOtherStored", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		block := make(chan struct{})
		defer close(block)
		preferred.set(func(p *fakePod) { p.block = block })

		done := make(chan error, 1)
		go func() { done <- ba.Put(ctx, d, []byte("put")) }()
		s.clock.fireTimer(t, 1)
		require.NoError(t, <-done)
		require.True(t, other.has(d))
		require.False(t, preferred.has(d))
	})

	t.Run("SlowHomeIsWaitedForWhenTheOtherFailed", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		block := make(chan struct{})
		preferred.set(func(p *fakePod) { p.block = block })
		other.set(func(p *fakePod) { p.err = status.Error(codes.Unavailable, "Pod is stopped") })

		done := make(chan error, 1)
		go func() { done <- ba.Put(ctx, d, []byte("put")) }()
		select {
		case <-done:
			t.Fatal("Put returned before the only remaining home answered")
		case <-time.After(50 * time.Millisecond):
		}
		close(block)
		require.NoError(t, <-done)
		require.True(t, preferred.has(d))
	})
}

func keyOf(s *replicatedSetup, pod *fakePod) string {
	for index, p := range s.pods {
		if p == pod {
			return fmt.Sprintf("%d", index)
		}
	}
	panic("unknown pod")
}

func TestReplicatedShardingGetFromOneHome(t *testing.T) {
	ctx := context.Background()
	d := newTestDigest("get")
	unavailable := status.Error(codes.Unavailable, "Pod is stopped")

	t.Run("PreferredHomeHit", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.items[d] = []byte("preferred") })
		value, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Equal(t, []byte("preferred"), value)
		require.Equal(t, 0, other.callCount())
	})

	t.Run("FallsThroughOnNotFound", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		_, other := s.homes(d)
		other.set(func(p *fakePod) { p.items[d] = []byte("other") })
		value, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Equal(t, []byte("other"), value)
	})

	t.Run("FallsThroughOnUnavailable", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = unavailable })
		other.set(func(p *fakePod) { p.items[d] = []byte("other") })
		value, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Equal(t, []byte("other"), value)
	})

	t.Run("NotFoundBeatsUnavailable", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		_, other := s.homes(d)
		other.set(func(p *fakePod) { p.err = unavailable })
		_, err := ba.Get(ctx, d)
		require.Equal(t, codes.NotFound, status.Code(err))
	})

	t.Run("BothUnavailable", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = unavailable })
		other.set(func(p *fakePod) { p.err = status.Error(codes.Internal, "Disk on fire") })
		_, err := ba.Get(ctx, d)
		require.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("NonInfrastructureErrorIsReturned", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = status.Error(codes.PermissionDenied, "Not allowed") })
		other.set(func(p *fakePod) { p.items[d] = []byte("other") })
		_, err := ba.Get(ctx, d)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("SlowPreferredHomeIsHedged", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		block := make(chan struct{})
		defer close(block)
		preferred.set(func(p *fakePod) { p.block = block })
		other.set(func(p *fakePod) { p.items[d] = []byte("other") })

		type result struct {
			value []byte
			err   error
		}
		done := make(chan result, 1)
		go func() {
			value, err := ba.Get(ctx, d)
			done <- result{value, err}
		}()
		s.clock.fireTimer(t, 1)
		r := <-done
		require.NoError(t, r.err)
		require.Equal(t, []byte("other"), r.value)
	})

	t.Run("BothHomesSlowIsWaitedFor", func(t *testing.T) {
		// A timeout never turns a slow answer into a failure:
		// when both homes are slow, as when both refresh old
		// blocks, the Get waits for them.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		preferred, other := s.homes(d)
		block := make(chan struct{})
		preferred.set(func(p *fakePod) {
			p.block = block
			p.items[d] = []byte("preferred")
		})
		other.set(func(p *fakePod) { p.block = block })

		done := make(chan error, 1)
		go func() {
			_, err := ba.Get(ctx, d)
			done <- err
		}()
		s.clock.fireTimer(t, 1)
		select {
		case <-done:
			t.Fatal("Get returned while both homes were still working")
		case <-time.After(50 * time.Millisecond):
		}
		close(block)
		require.NoError(t, <-done)
	})
}

func TestReplicatedShardingGetFromBothHomes(t *testing.T) {
	ctx := context.Background()
	d := newTestDigest("action")
	policy := sharding.ReplicationPolicy{ReadBothHomes: true}

	t.Run("PreferredHomeWins", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, policy)
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.items[d] = []byte("preferred") })
		other.set(func(p *fakePod) { p.items[d] = []byte("other") })
		value, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Equal(t, []byte("preferred"), value)
		require.Equal(t, 1, other.callCount())
	})

	t.Run("OtherHomeWhenPreferredLacksIt", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, policy)
		_, other := s.homes(d)
		other.set(func(p *fakePod) { p.items[d] = []byte("other") })
		value, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Equal(t, []byte("other"), value)
	})

	t.Run("NotFoundOnBoth", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, policy)
		_, err := ba.Get(ctx, d)
		require.Equal(t, codes.NotFound, status.Code(err))
	})

	t.Run("SlowHomeIsGivenUpOn", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, policy)
		preferred, other := s.homes(d)
		block := make(chan struct{})
		defer close(block)
		preferred.set(func(p *fakePod) { p.block = block })
		other.set(func(p *fakePod) { p.items[d] = []byte("other") })

		type result struct {
			value []byte
			err   error
		}
		done := make(chan result, 1)
		go func() {
			value, err := ba.Get(ctx, d)
			done <- result{value, err}
		}()
		s.clock.fireTimer(t, 1)
		r := <-done
		require.NoError(t, r.err)
		require.Equal(t, []byte("other"), r.value)
	})
}

func TestReplicatedShardingFindMissing(t *testing.T) {
	ctx := context.Background()
	unavailable := status.Error(codes.Unavailable, "Pod is stopped")

	t.Run("EmptySetMakesNoCalls", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		missing, err := ba.FindMissing(ctx, digest.EmptySet)
		require.NoError(t, err)
		require.True(t, missing.Empty())
		for _, pod := range s.pods {
			require.Equal(t, 0, pod.callCount())
		}
	})

	t.Run("MixedBatch", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})

		onBoth := newTestDigest("on both")
		onOne := newTestDigest("on one")
		onNeither := newTestDigest("on neither")
		for _, d := range []digest.Digest{onBoth} {
			preferred, other := s.homes(d)
			preferred.set(func(p *fakePod) { p.items[d] = nil })
			other.set(func(p *fakePod) { p.items[d] = nil })
		}
		_, other := s.homes(onOne)
		other.set(func(p *fakePod) { p.items[onOne] = nil })

		missing, err := ba.FindMissing(ctx, digest.NewSetBuilder(3).Add(onBoth).Add(onOne).Add(onNeither).Build())
		require.NoError(t, err)
		require.Equal(t, []digest.Digest{onNeither}, missing.Items())
	})

	t.Run("OneHomeFailedOtherSaysMissing", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		d := newTestDigest("missing")
		preferred, _ := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = unavailable })
		missing, err := ba.FindMissing(ctx, d.ToSingletonSet())
		require.NoError(t, err)
		require.Equal(t, []digest.Digest{d}, missing.Items())
	})

	t.Run("OneHomeFailedOtherSaysPresent", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		d := newTestDigest("present")
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = unavailable })
		other.set(func(p *fakePod) { p.items[d] = nil })
		missing, err := ba.FindMissing(ctx, d.ToSingletonSet())
		require.NoError(t, err)
		require.True(t, missing.Empty())
	})

	t.Run("BothHomesFailedIsUnresolved", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		d := newTestDigest("unresolved")
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = unavailable })
		other.set(func(p *fakePod) { p.err = status.Error(codes.Internal, "Disk on fire") })
		_, err := ba.FindMissing(ctx, d.ToSingletonSet())
		require.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("TerminalErrorForUnresolvedDigest", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		d := newTestDigest("denied")
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.err = status.Error(codes.PermissionDenied, "Not allowed") })
		other.set(func(p *fakePod) { p.err = unavailable })
		_, err := ba.FindMissing(ctx, d.ToSingletonSet())
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("OnePodsErrorDoesNotFailResolvedDigests", func(t *testing.T) {
		// Local storage fails a whole FindMissing() with
		// InvalidArgument when it refreshes one corrupt blob.
		// The other home answers for every digest.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		d := newTestDigest("corrupt neighbour")
		preferred, other := s.homes(d)
		preferred.set(func(p *fakePod) { p.findMissingErr = status.Error(codes.InvalidArgument, "Digest mismatch") })
		other.set(func(p *fakePod) { p.items[d] = nil })
		missing, err := ba.FindMissing(ctx, d.ToSingletonSet())
		require.NoError(t, err)
		require.True(t, missing.Empty())
	})

	t.Run("StragglerIsGivenUpOn", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		d := newTestDigest("straggler")
		preferred, other := s.homes(d)
		block := make(chan struct{})
		defer close(block)
		preferred.set(func(p *fakePod) { p.block = block })
		other.set(func(p *fakePod) { p.items[d] = nil })

		done := make(chan error, 1)
		go func() {
			missing, err := ba.FindMissing(ctx, d.ToSingletonSet())
			if err == nil && !missing.Empty() {
				err = fmt.Errorf("unexpected missing digests: %v", missing.Items())
			}
			done <- err
		}()
		s.clock.fireTimer(t, 1)
		require.NoError(t, <-done)
	})

	t.Run("BothHomesSlowIsWaitedFor", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		ba := s.newClient(t, sharding.ReplicationPolicy{})
		d := newTestDigest("both slow")
		preferred, other := s.homes(d)
		block := make(chan struct{})
		preferred.set(func(p *fakePod) { p.block = block })
		other.set(func(p *fakePod) {
			p.block = block
			p.items[d] = nil
		})

		done := make(chan error, 1)
		go func() {
			_, err := ba.FindMissing(ctx, d.ToSingletonSet())
			done <- err
		}()
		select {
		case <-done:
			t.Fatal("FindMissing returned while both homes were still working")
		case <-time.After(50 * time.Millisecond):
		}
		close(block)
		require.NoError(t, <-done)
	})
}

func TestReplicatedShardingGetCapabilities(t *testing.T) {
	s := newReplicatedSetup(t, fourPodsInTwoZones)
	ba := s.newClient(t, sharding.ReplicationPolicy{})
	for _, pod := range s.pods[:2] {
		pod.set(func(p *fakePod) { p.err = status.Error(codes.Unavailable, "Pod is stopped") })
	}
	// Whichever pod is picked, a stopped one is skipped for the
	// next. Pods 0 and 1 are stopped, so some calls fail, but not
	// all.
	succeeded := 0
	for i := 0; i < 20; i++ {
		if _, err := ba.GetCapabilities(context.Background(), digest.EmptyInstanceName); err == nil {
			succeeded++
		}
	}
	require.Greater(t, succeeded, 0)
}

// TestReplicatedShardingFreshClientAfterOnePodStops is the first
// pass's acceptance test: write both copies, stop one pod, start a
// fresh client, and read every previously confirmed blob without a
// rebuild. It runs with every pod of a 6 + 6 layout as the stopped one.
func TestReplicatedShardingFreshClientAfterOnePodStops(t *testing.T) {
	ctx := context.Background()
	s := newReplicatedSetup(t, twoZones(12))
	writer := s.newClient(t, sharding.ReplicationPolicy{})

	var corpus []digest.Digest
	for i := 0; i < 2000; i++ {
		d := newTestDigest(fmt.Sprintf("blob %d", i))
		require.NoError(t, writer.Put(ctx, d, []byte(fmt.Sprintf("blob %d", i))))
		// Confirm both copies.
		preferred, other := s.homes(d)
		require.True(t, preferred.has(d))
		require.True(t, other.has(d))
		corpus = append(corpus, d)
	}
	allDigests := digest.NewSetBuilder(len(corpus))
	for _, d := range corpus {
		allDigests.Add(d)
	}

	for stopped, pod := range s.pods {
		pod.set(func(p *fakePod) { p.err = status.Error(codes.Unavailable, "Pod is stopped") })

		for _, policy := range []sharding.ReplicationPolicy{{}, {ReadBothHomes: true}} {
			reader := s.newClient(t, policy)
			for i, d := range corpus {
				value, err := reader.Get(ctx, d)
				require.NoError(t, err, "pod %d stopped, blob %d", stopped, i)
				require.Equal(t, []byte(fmt.Sprintf("blob %d", i)), value)
			}
			missing, err := reader.FindMissing(ctx, allDigests.Build())
			require.NoError(t, err, "pod %d stopped", stopped)
			require.True(t, missing.Empty(), "pod %d stopped: %d reported missing", stopped, missing.Length())
		}

		pod.set(func(p *fakePod) { p.err = nil })
	}
}
