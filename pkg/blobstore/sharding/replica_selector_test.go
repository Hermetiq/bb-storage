package sharding_test

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/sharding"
	"github.com/stretchr/testify/require"
)

// newShards returns n shards with keys "0" to "n-1" and weight 1.
func newShards(n int) []sharding.Shard {
	shards := make([]sharding.Shard, 0, n)
	for i := 0; i < n; i++ {
		shards = append(shards, sharding.Shard{Key: fmt.Sprintf("%d", i), Weight: 1})
	}
	return shards
}

// twoZones returns failure domains for n shards, the first half in
// zone a and the second half in zone b.
func twoZones(n int) []string {
	domains := make([]string, 0, n)
	for i := 0; i < n; i++ {
		if i < n/2 {
			domains = append(domains, "a")
		} else {
			domains = append(domains, "b")
		}
	}
	return domains
}

// getShardAmong returns the key of the shard that plain rendezvous
// hashing picks among a subset of shards.
func getShardAmong(t *testing.T, shards []sharding.Shard, hash uint64) string {
	selector, err := sharding.NewRendezvousShardSelector(shards)
	require.NoError(t, err)
	return shards[selector.GetShard(hash)].Key
}

func TestRendezvousReplicaSelectorRequiresTwoShards(t *testing.T) {
	_, err := sharding.NewRendezvousReplicaSelector(newShards(1), []string{""})
	require.Error(t, err)

	_, err = sharding.NewRendezvousReplicaSelector(newShards(2), []string{""})
	require.Error(t, err)
}

func TestRendezvousReplicaSelectorFirstHomeIsGetShard(t *testing.T) {
	// Turning replication on must keep every item on the shard that
	// holds it today.
	shards := newShards(12)
	shardSelector, err := sharding.NewRendezvousShardSelector(shards)
	require.NoError(t, err)
	replicaSelector, err := sharding.NewRendezvousReplicaSelector(shards, twoZones(12))
	require.NoError(t, err)

	r := rand.New(rand.NewSource(1))
	for i := 0; i < 100000; i++ {
		hash := r.Uint64()
		first, _ := replicaSelector.GetHomes(hash)
		require.Equal(t, shardSelector.GetShard(hash), first)
		require.Equal(t, shardSelector.GetShard(hash), replicaSelector.GetShard(hash))
	}
}

func TestRendezvousReplicaSelectorSecondHome(t *testing.T) {
	shards := newShards(12)
	domains := twoZones(12)
	replicaSelector, err := sharding.NewRendezvousReplicaSelector(shards, domains)
	require.NoError(t, err)

	r := rand.New(rand.NewSource(2))
	for i := 0; i < 20000; i++ {
		hash := r.Uint64()
		first, second := replicaSelector.GetHomes(hash)
		require.NotEqual(t, first, second)
		require.NotEqual(t, domains[first], domains[second])

		// By definition, the second home is the best-scoring
		// shard in a domain other than the first home's.
		var otherDomain []sharding.Shard
		for index, shard := range shards {
			if domains[index] != domains[first] {
				otherDomain = append(otherDomain, shard)
			}
		}
		require.Equal(t, getShardAmong(t, otherDomain, hash), shards[second].Key)
	}
}

func TestRendezvousReplicaSelectorWithoutDomainsIsTopTwo(t *testing.T) {
	// With every shard in one domain, or no domains known, the
	// homes are the two best scores.
	shards := newShards(12)
	oneZone := make([]string, 12)
	for i := range oneZone {
		oneZone[i] = "z"
	}
	sameDomain, err := sharding.NewRendezvousReplicaSelector(shards, oneZone)
	require.NoError(t, err)
	unknownDomains, err := sharding.NewRendezvousReplicaSelector(shards, make([]string, 12))
	require.NoError(t, err)

	r := rand.New(rand.NewSource(3))
	for i := 0; i < 20000; i++ {
		hash := r.Uint64()
		first, second := sameDomain.GetHomes(hash)
		first2, second2 := unknownDomains.GetHomes(hash)
		require.Equal(t, first, first2)
		require.Equal(t, second, second2)

		// The second-best score is what plain rendezvous
		// hashing picks once the first home is removed.
		remaining := append(append([]sharding.Shard{}, shards[:first]...), shards[first+1:]...)
		require.Equal(t, getShardAmong(t, remaining, hash), shards[second].Key)
	}
}

func TestRendezvousReplicaSelectorRemovingShardKeepsOtherHome(t *testing.T) {
	shards := newShards(12)
	domains := twoZones(12)
	full, err := sharding.NewRendezvousReplicaSelector(shards, domains)
	require.NoError(t, err)

	for removed := range shards {
		remainingShards := append(append([]sharding.Shard{}, shards[:removed]...), shards[removed+1:]...)
		remainingDomains := append(append([]string{}, domains[:removed]...), domains[removed+1:]...)
		reduced, err := sharding.NewRendezvousReplicaSelector(remainingShards, remainingDomains)
		require.NoError(t, err)

		r := rand.New(rand.NewSource(int64(4 + removed)))
		for i := 0; i < 5000; i++ {
			hash := r.Uint64()
			first, second := full.GetHomes(hash)
			newFirst, newSecond := reduced.GetHomes(hash)
			newHomes := []string{remainingShards[newFirst].Key, remainingShards[newSecond].Key}
			switch removed {
			case first:
				require.Contains(t, newHomes, shards[second].Key)
			case second:
				require.Contains(t, newHomes, shards[first].Key)
			default:
				require.ElementsMatch(t, []string{shards[first].Key, shards[second].Key}, newHomes)
			}
		}
	}
}

func TestRendezvousReplicaSelectorShares(t *testing.T) {
	// With 6 + 6 shards in two zones, every shard is a home for about
	// a sixth of all items.
	replicaSelector, err := sharding.NewRendezvousReplicaSelector(newShards(12), twoZones(12))
	require.NoError(t, err)

	counts := make([]int, 12)
	const items = 120000
	r := rand.New(rand.NewSource(5))
	for i := 0; i < items; i++ {
		first, second := replicaSelector.GetHomes(r.Uint64())
		counts[first]++
		counts[second]++
	}
	for index, count := range counts {
		require.InDelta(t, 1.0/6, float64(count)/items, 0.01, "shard %d", index)
	}
}

func TestRendezvousReplicaSelectorRollToKnownDomains(t *testing.T) {
	// Storage pods learn their domains one at a time as they roll to
	// an image that reports them. Pods whose domains are still
	// unknown are domains of their own, which keeps every pod well
	// under a quarter of all items throughout.
	shards := newShards(12)
	domains := make([]string, 12)
	for rolled := 11; rolled >= 0; rolled-- {
		domains[rolled] = twoZones(12)[rolled]
		replicaSelector, err := sharding.NewRendezvousReplicaSelector(shards, domains)
		require.NoError(t, err)

		counts := make([]int, 12)
		const items = 60000
		r := rand.New(rand.NewSource(int64(6 + rolled)))
		for i := 0; i < items; i++ {
			first, second := replicaSelector.GetHomes(r.Uint64())
			counts[first]++
			counts[second]++
		}
		for index, count := range counts {
			require.Less(t, float64(count)/items, 0.25, "shard %d with %d pods rolled", index, 12-rolled)
		}
	}
}
