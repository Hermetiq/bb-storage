package sharding

import (
	"fmt"
	"sync/atomic"
)

// ReplicaSelector picks the two shards, or homes, that store an item.
//
// The first home must be the shard that ShardSelector.GetShard()
// returns for the same hash, so that turning replication on keeps
// every item on the shard that holds it today.
type ReplicaSelector interface {
	ShardSelector

	// GetHomes returns the indices of an item's two homes, as passed
	// to the constructor. The two are always different.
	GetHomes(hash uint64) (first, second int)

	// SetFailureDomains replaces the failure domains of all shards,
	// in the order passed to the constructor. An empty string makes
	// a shard a failure domain of its own. Only items' second homes
	// can move as a result.
	SetFailureDomains(failureDomains []string)
}

type rendezvousReplicaSelector struct {
	*rendezvousShardSelector

	// The failure domain of every shard, by the index passed to the
	// constructor. Domains are small integers; a shard without a
	// known domain gets one of its own. Stored atomically, so that
	// domains learned at runtime can replace it.
	domains atomic.Pointer[[]int]
}

// NewRendezvousReplicaSelector creates a ReplicaSelector that ranks
// shards with Rendezvous Hashing, exactly as NewRendezvousShardSelector
// does, and places an item's homes as follows:
//
//   - The first home is the best-scoring shard: the shard GetShard()
//     returns.
//   - The second home is the best-scoring shard in a different failure
//     domain from the first. If every shard is in the first home's
//     domain, it is the second-best shard.
//
// failureDomains holds the failure domain of every shard, in the same
// order as shards. An empty string means the domain isn't known, and
// the shard is then a failure domain of its own.
//
// Because the second home only depends on scores and domains, which
// shards are up never changes placement, and removing a shard keeps
// the other home of each of its items.
func NewRendezvousReplicaSelector(shards []Shard, failureDomains []string) (ReplicaSelector, error) {
	if len(shards) < 2 {
		return nil, fmt.Errorf("storing two copies of every item requires at least two shards, while %d were provided", len(shards))
	}
	if len(failureDomains) != len(shards) {
		return nil, fmt.Errorf("%d failure domains were provided for %d shards", len(failureDomains), len(shards))
	}
	shardSelector, err := NewRendezvousShardSelector(shards)
	if err != nil {
		return nil, err
	}
	s := &rendezvousReplicaSelector{
		rendezvousShardSelector: shardSelector.(*rendezvousShardSelector),
	}
	s.SetFailureDomains(failureDomains)
	return s, nil
}

func (s *rendezvousReplicaSelector) SetFailureDomains(failureDomains []string) {
	ids := make(map[string]int, len(failureDomains))
	domains := make([]int, len(failureDomains))
	nextID := 0
	for index, name := range failureDomains {
		if name == "" {
			// No known domain: a domain of its own.
			domains[index] = nextID
			nextID++
			continue
		}
		id, ok := ids[name]
		if !ok {
			id = nextID
			nextID++
			ids[name] = id
		}
		domains[index] = id
	}
	s.domains.Store(&domains)
}

func (s *rendezvousReplicaSelector) GetHomes(hash uint64) (int, int) {
	domains := *s.domains.Load()
	first := s.GetShard(hash)
	firstDomain := domains[first]

	// Iterate in the same order as GetShard(), keeping the first
	// strictly-best score, so that ties are broken consistently.
	var bestOther, bestAny uint64
	otherIndex, anyIndex := -1, -1
	for _, shard := range s.shards {
		if shard.index == first {
			continue
		}
		current := score(splitmix64(shard.hash^hash), shard.weight)
		if anyIndex < 0 || current > bestAny {
			bestAny = current
			anyIndex = shard.index
		}
		if domains[shard.index] != firstDomain && (otherIndex < 0 || current > bestOther) {
			bestOther = current
			otherIndex = shard.index
		}
	}
	if otherIndex >= 0 {
		return first, otherIndex
	}
	return first, anyIndex
}
