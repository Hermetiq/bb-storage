package handoff_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/sharding"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/handoff"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// podHintSender is a sharding.HintSender that leaves hints with the
// hint holder of an in-process pod, failing while the pod is down.
type podHintSender struct {
	pod    *memPod
	holder *handoff.HintHolder
}

func (s podHintSender) AddHint(ctx context.Context, targetShardKey string, blobDigest digest.Digest) error {
	s.pod.mu.Lock()
	down := s.pod.down
	s.pod.mu.Unlock()
	if down {
		return status.Error(codes.Unavailable, "Pod is down")
	}
	return s.holder.AddHints(targetShardKey, handoff_pb.StorageType_CHUNK, []digest.Digest{blobDigest})
}

// rollCluster is a sharded storage of in-process pods, each with a
// hint holder, in two failure domains.
type rollCluster struct {
	keys    []string
	domains []string
	pods    []*memPod
	holders []*handoff.HintHolder
}

func newRollCluster(t *testing.T, podsPerDomain int) *rollCluster {
	c := &rollCluster{}
	for i := 0; i < 2*podsPerDomain; i++ {
		c.keys = append(c.keys, fmt.Sprintf("storage-%d", i))
		c.domains = append(c.domains, fmt.Sprintf("zone-%d", i%2))
		c.pods = append(c.pods, newMemPod())
	}
	for i, pod := range c.pods {
		targets := map[string]blobstore.BlobAccess[[]byte]{}
		var peers []string
		for j, peer := range c.pods {
			if j != i {
				targets[c.keys[j]] = peer
				peers = append(peers, c.keys[j])
			}
		}
		c.holders = append(c.holders, handoff.NewHintHolder(
			map[handoff_pb.StorageType]handoff.Store{
				handoff_pb.StorageType_CHUNK: handoff.NewBlobAccessStore[[]byte](pod, targets, false),
			},
			peers,
			&manualClock{},
			handoff.MaximumHints,
		))
	}
	return c
}

// run starts every pod's hint delivery.
func (c *rollCluster) run(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for _, holder := range c.holders {
		go holder.Run(ctx, nil, nil)
	}
}

// newClient creates a client process that has just started.
func (c *rollCluster) newClient(t *testing.T, withHints bool) blobstore.BlobAccess[[]byte] {
	backends := make([]sharding.ShardBackend[[]byte], 0, len(c.pods))
	shards := make([]sharding.Shard, 0, len(c.pods))
	var hintSenders []sharding.HintSender
	for i, pod := range c.pods {
		backends = append(backends, sharding.ShardBackend[[]byte]{Backend: pod, Key: c.keys[i]})
		shards = append(shards, sharding.Shard{Key: c.keys[i], Weight: 1})
		if withHints {
			hintSenders = append(hintSenders, podHintSender{pod: pod, holder: c.holders[i]})
		}
	}
	selector, err := sharding.NewRendezvousReplicaSelector(shards, c.domains)
	require.NoError(t, err)
	return sharding.NewReplicatedShardingBlobAccess(
		backends,
		selector,
		sharding.ReplicationPolicy{HandoffStorageType: handoff_pb.StorageType_CHUNK},
		&manualClock{},
		5*time.Second,
		hintSenders,
		nil,
		"test",
	)
}

// waitUntilReady waits as the readiness check of a restarted pod
// does: until no peer holds hints for it. Asking also makes the
// holders try the pod at once.
func (c *rollCluster) waitUntilReady(t *testing.T, index int) {
	require.Eventually(t, func() bool {
		for i, holder := range c.holders {
			if i != index && holder.CountHints(c.keys[index]) > 0 {
				return false
			}
		}
		return true
	}, 10*time.Second, time.Millisecond)
}

// TestRollingRestartKeepsWritesMadeDuringIt is the roll test of the
// design, in process: write a corpus while pod A restarts, restart
// each other pod B next with no reads in between, and while B is down,
// read every item from a fresh client.
func TestRollingRestartKeepsWritesMadeDuringIt(t *testing.T) {
	c := newRollCluster(t, 6)
	c.run(t)
	ctx := context.Background()
	const a = 0

	// Pod A restarts. Writes made meanwhile store one copy where A
	// is a home, and leave a hint with the other home.
	c.pods[a].setDown(true)
	writer := c.newClient(t, true)
	corpus := newDigests("roll", 26*26)
	for _, d := range corpus {
		require.NoError(t, writer.Put(ctx, d, []byte(d.GetHashString())))
	}
	homedOnA := 0
	for _, holder := range c.holders {
		homedOnA += int(holder.CountHints(c.keys[a]))
	}
	require.Greater(t, homedOnA, 50, "The corpus should have many items homed on A")

	// A returns, and reports ready once its peers handed over
	// what it missed.
	c.pods[a].setDown(false)
	c.waitUntilReady(t, a)

	// Whichever pod is stopped next, a fresh client reads every
	// item written while A was down.
	for b := range c.pods {
		if b == a {
			continue
		}
		c.pods[b].setDown(true)
		reader := c.newClient(t, true)
		for _, d := range corpus {
			value, err := reader.Get(ctx, d)
			require.NoError(t, err, "Item %s with pod %d stopped", d, b)
			require.Equal(t, []byte(d.GetHashString()), value)
		}
		c.pods[b].setDown(false)
	}
}

// TestRollingRestartWithoutHintsLosesItems shows that the roll test
// above depends on handoff: without hints, stopping A's partner after
// A returns makes items unreadable.
func TestRollingRestartWithoutHintsLosesItems(t *testing.T) {
	c := newRollCluster(t, 6)
	ctx := context.Background()
	const a = 0

	c.pods[a].setDown(true)
	writer := c.newClient(t, false)
	corpus := newDigests("no-hints", 26*26)
	for _, d := range corpus {
		require.NoError(t, writer.Put(ctx, d, []byte("value")))
	}
	c.pods[a].setDown(false)

	misses := 0
	for b := range c.pods {
		if b == a {
			continue
		}
		c.pods[b].setDown(true)
		reader := c.newClient(t, false)
		for _, d := range corpus {
			if _, err := reader.Get(ctx, d); err != nil {
				misses++
			}
		}
		c.pods[b].setDown(false)
	}
	require.Greater(t, misses, 0)
}
