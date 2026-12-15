package sharding_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/blobstore/sharding"
	"github.com/buildbarn/bb-storage/pkg/digest"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	repairedPolicy   = sharding.ReplicationPolicy{HandoffStorageType: handoff_pb.StorageType_CHUNK}
	repairedACPolicy = sharding.ReplicationPolicy{ReadBothHomes: true, HandoffStorageType: handoff_pb.StorageType_ACTION_RESULT}
)

// homeIndexes returns a digest's preferred and other home, as backend
// indexes.
func (s *replicatedSetup) homeIndexes(d digest.Digest) (int, int) {
	preferred, other := s.homes(d)
	indexOf := func(p *fakePod) int {
		for i, pod := range s.pods {
			if pod == p {
				return i
			}
		}
		panic("unknown pod")
	}
	return indexOf(preferred), indexOf(other)
}

type hintCall struct {
	stored int
	target string
	digest digest.Digest
}

// recordingHintSenders records the hints left with each backend.
type recordingHintSenders struct {
	mu    sync.Mutex
	calls []hintCall
	err   error
}

type recordingHintSender struct {
	r     *recordingHintSenders
	index int
}

func (s recordingHintSender) AddHint(ctx context.Context, targetShardKey string, blobDigest digest.Digest) error {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	s.r.calls = append(s.r.calls, hintCall{stored: s.index, target: targetShardKey, digest: blobDigest})
	return s.r.err
}

func (r *recordingHintSenders) senders(n int) []sharding.HintSender {
	senders := make([]sharding.HintSender, 0, n)
	for i := 0; i < n; i++ {
		senders = append(senders, recordingHintSender{r: r, index: i})
	}
	return senders
}

type repairCall struct {
	digest         digest.Digest
	source, target int
}

type recordingRepairer struct {
	mu    sync.Mutex
	calls []repairCall
}

func (r *recordingRepairer) Repair(blobDigest digest.Digest, source, target int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, repairCall{digest: blobDigest, source: source, target: target})
}

func (r *recordingRepairer) get() []repairCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]repairCall(nil), r.calls...)
}

func TestReplicatedShardingDegradedPutLeavesHint(t *testing.T) {
	ctx := context.Background()
	d := newTestDigest("hint")
	stopped := status.Error(codes.Unavailable, "Pod is stopped")

	t.Run("HintWithHomeThatStored", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		hints := &recordingHintSenders{}
		ba := s.newClientWithHandoff(t, repairedPolicy, hints.senders(4), nil)
		preferred, other := s.homeIndexes(d)
		s.pods[preferred].set(func(p *fakePod) { p.err = stopped })

		require.NoError(t, ba.Put(ctx, d, []byte("value")))
		require.Equal(t, []hintCall{{stored: other, target: s.backends()[preferred].Key, digest: d}}, hints.calls)
	})

	t.Run("NoHintWhenBothStored", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		hints := &recordingHintSenders{}
		ba := s.newClientWithHandoff(t, repairedPolicy, hints.senders(4), nil)
		require.NoError(t, ba.Put(ctx, d, []byte("value")))
		require.Empty(t, hints.calls)
	})

	t.Run("FailedHintStillSucceeds", func(t *testing.T) {
		// The item has one copy until repair finds the gap.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		hints := &recordingHintSenders{err: status.Error(codes.Unavailable, "Holder is down")}
		ba := s.newClientWithHandoff(t, repairedPolicy, hints.senders(4), nil)
		_, other := s.homeIndexes(d)
		s.pods[other].set(func(p *fakePod) { p.err = stopped })
		require.NoError(t, ba.Put(ctx, d, []byte("value")))
		require.Len(t, hints.calls, 1)
	})

	t.Run("NotHandedOff", func(t *testing.T) {
		// Stores such as the ISCC and FSAC leave no hints.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		hints := &recordingHintSenders{}
		ba := s.newClientWithHandoff(t, sharding.ReplicationPolicy{}, hints.senders(4), nil)
		preferred, _ := s.homeIndexes(d)
		s.pods[preferred].set(func(p *fakePod) { p.err = stopped })
		require.NoError(t, ba.Put(ctx, d, []byte("value")))
		require.Empty(t, hints.calls)
	})
}

func TestReplicatedShardingFindsGaps(t *testing.T) {
	ctx := context.Background()
	d := newTestDigest("gap")

	t.Run("FindMissing", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		repairer := &recordingRepairer{}
		ba := s.newClientWithHandoff(t, repairedPolicy, nil, repairer)
		preferred, other := s.homeIndexes(d)
		s.pods[other].items[d] = []byte("value")

		missing, err := ba.FindMissing(ctx, digest.NewSetBuilder(1).Add(d).Build())
		require.NoError(t, err)
		require.True(t, missing.Empty())
		require.Equal(t, []repairCall{{digest: d, source: other, target: preferred}}, repairer.get())
	})

	t.Run("FindMissingOneHomeFailed", func(t *testing.T) {
		// A home that couldn't answer isn't a gap.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		repairer := &recordingRepairer{}
		ba := s.newClientWithHandoff(t, repairedPolicy, nil, repairer)
		preferred, other := s.homeIndexes(d)
		s.pods[other].items[d] = []byte("value")
		s.pods[preferred].set(func(p *fakePod) { p.err = status.Error(codes.Unavailable, "Pod is stopped") })

		_, err := ba.FindMissing(ctx, digest.NewSetBuilder(1).Add(d).Build())
		require.NoError(t, err)
		require.Empty(t, repairer.get())
	})

	t.Run("GetHitAfterNotFound", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		repairer := &recordingRepairer{}
		ba := s.newClientWithHandoff(t, repairedPolicy, nil, repairer)
		preferred, other := s.homeIndexes(d)
		s.pods[other].items[d] = []byte("value")

		value, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Equal(t, []byte("value"), value)
		require.Equal(t, []repairCall{{digest: d, source: other, target: preferred}}, repairer.get())
	})

	t.Run("ActionCacheOneHomeLacksResult", func(t *testing.T) {
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		repairer := &recordingRepairer{}
		ba := s.newClientWithHandoff(t, repairedACPolicy, nil, repairer)
		preferred, other := s.homeIndexes(d)
		s.pods[preferred].items[d] = []byte("result")

		value, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Equal(t, []byte("result"), value)
		require.Equal(t, []repairCall{{digest: d, source: preferred, target: other}}, repairer.get())
	})

	t.Run("ActionCacheDifferentResults", func(t *testing.T) {
		// Both homes hold a stored result: the preferred home's is
		// returned, and neither is overwritten.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		repairer := &recordingRepairer{}
		ba := s.newClientWithHandoff(t, repairedACPolicy, nil, repairer)
		preferred, other := s.homeIndexes(d)
		s.pods[preferred].items[d] = []byte("preferred result")
		s.pods[other].items[d] = []byte("other result")

		value, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Equal(t, []byte("preferred result"), value)
		require.Empty(t, repairer.get())
	})

	t.Run("NotRepaired", func(t *testing.T) {
		// The ISCC and FSAC aren't repaired.
		s := newReplicatedSetup(t, fourPodsInTwoZones)
		repairer := &recordingRepairer{}
		ba := s.newClientWithHandoff(t, sharding.ReplicationPolicy{}, nil, repairer)
		_, other := s.homeIndexes(d)
		s.pods[other].items[d] = []byte("value")

		_, err := ba.Get(ctx, d)
		require.NoError(t, err)
		require.Empty(t, repairer.get())
	})
}

func runRepairQueue(t *testing.T, rq *sharding.RepairQueue[[]byte], concurrency int) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		rq.Run(ctx, concurrency)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func TestRepairQueueCopies(t *testing.T) {
	s := newReplicatedSetup(t, fourPodsInTwoZones)
	rq := sharding.NewRepairQueue(s.backends(), false, s.clock, 100, 4, "test")
	missingOnTarget, presentOnTarget := newTestDigest("repair-copy"), newTestDigest("repair-skip")
	s.pods[0].items[missingOnTarget] = []byte("value")
	s.pods[0].items[presentOnTarget] = []byte("value")
	s.pods[1].items[presentOnTarget] = []byte("value")

	// Repair returns at once, before the copy.
	rq.Repair(missingOnTarget, 0, 1)
	rq.Repair(presentOnTarget, 0, 1)
	require.False(t, s.pods[1].has(missingOnTarget))

	putsBefore := s.pods[1].callCount()
	runRepairQueue(t, rq, 2)
	require.Eventually(t, func() bool { return s.pods[1].has(missingOnTarget) }, 5*time.Second, time.Millisecond)
	// The target had the other item: it was asked, not written.
	require.Eventually(t, func() bool { return s.pods[1].callCount() == putsBefore+3 }, 5*time.Second, time.Millisecond)
}

func TestRepairQueueDoesNotOverwriteActionResults(t *testing.T) {
	s := newReplicatedSetup(t, fourPodsInTwoZones)
	rq := sharding.NewRepairQueue(s.backends(), true, s.clock, 100, 4, "test")
	d := newTestDigest("repair-ac")
	s.pods[0].items[d] = []byte("old result")
	s.pods[1].items[d] = []byte("new result")

	rq.Repair(d, 0, 1)
	runRepairQueue(t, rq, 1)
	require.Eventually(t, func() bool { return s.pods[1].callCount() == 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(10 * time.Millisecond)
	require.Equal(t, 1, s.pods[1].callCount())
	require.Equal(t, []byte("new result"), s.pods[1].items[d])
}

func TestRepairQueueBounds(t *testing.T) {
	s := newReplicatedSetup(t, fourPodsInTwoZones)
	rq := sharding.NewRepairQueue(s.backends(), false, s.clock, 2, 1, "test")
	a, b, c := newTestDigest("bound-a"), newTestDigest("bound-b"), newTestDigest("bound-c")
	for _, d := range []digest.Digest{a, b, c} {
		s.pods[0].items[d] = []byte("value")
	}

	// Entries are de-duplicated by digest and target while queued,
	// and dropped when the queue is full.
	rq.Repair(a, 0, 1)
	rq.Repair(a, 0, 1)
	rq.Repair(b, 0, 1)
	rq.Repair(c, 0, 1)

	// With at most one copy in flight per shard, a blocked target
	// holds back its other copies, but not copies to other shards.
	block := make(chan struct{})
	s.pods[1].set(func(p *fakePod) { p.block = block })
	runRepairQueue(t, rq, 4)
	require.Eventually(t, func() bool { return s.pods[1].callCount() == 1 }, 5*time.Second, time.Millisecond)
	d := newTestDigest("bound-other")
	s.pods[2].set(func(p *fakePod) { p.items[d] = []byte("value") })
	rq.Repair(d, 2, 3)
	require.Eventually(t, func() bool { return s.pods[3].has(d) }, 5*time.Second, time.Millisecond)
	time.Sleep(10 * time.Millisecond)
	require.Equal(t, 1, s.pods[1].callCount())

	s.pods[1].set(func(p *fakePod) { p.block = nil })
	close(block)
	require.Eventually(t, func() bool {
		return s.pods[1].has(a) && s.pods[1].has(b)
	}, 5*time.Second, time.Millisecond)
	require.False(t, s.pods[1].has(c))
}
