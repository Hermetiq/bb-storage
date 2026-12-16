package digest_test

import (
	"fmt"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/eviction"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

func TestExistenceCache(t *testing.T) {
	ctrl := gomock.NewController(t)

	clock := mock.NewMockClock(ctrl)
	existenceCache := digest.NewExistenceCache(clock, digest.KeyWithoutInstance, 2, time.Minute, eviction.NewLRUSet[string]())

	digests := []digest.Digest{
		digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "d41d8cd98f00b204e9800998ecf8427e", 5),
		digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "6fc422233a40a75a1f028e11c3cd1140", 7),
		digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "ebbbb099e9d2f7892d97ab3640ae8283", 9),
	}
	allDigests := digest.NewSetBuilder(0).
		Add(digests[0]).
		Add(digests[1]).
		Add(digests[2]).
		Build()

	// RemoveExisting() should not remove any digests initially.
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	require.Equal(
		t,
		allDigests,
		existenceCache.RemoveExisting(allDigests),
	)

	// Deleting nothing should have no effect.
	clock.EXPECT().Now().Return(time.Unix(1001, 0))
	existenceCache.Add(digest.EmptySet)
	clock.EXPECT().Now().Return(time.Unix(1002, 0))
	require.Equal(
		t,
		allDigests,
		existenceCache.RemoveExisting(allDigests),
	)

	// Mark the first two elements as existing. RemoveExisting()
	// should now start pruning them from the input set.
	clock.EXPECT().Now().Return(time.Unix(1003, 0))
	existenceCache.Add(digest.NewSetBuilder(0).
		Add(digests[0]).
		Add(digests[1]).
		Build())
	clock.EXPECT().Now().Return(time.Unix(1004, 0))
	require.Equal(
		t,
		digests[2].ToSingletonSet(),
		existenceCache.RemoveExisting(allDigests),
	)

	// If we touch digests[1] and insert digests[2], digests[0]
	// should be knocked out of the LRU cache.
	clock.EXPECT().Now().Return(time.Unix(1005, 0))
	require.Equal(
		t,
		digest.EmptySet,
		existenceCache.RemoveExisting(digest.NewSetBuilder(0).
			Add(digests[1]).
			Build()),
	)
	clock.EXPECT().Now().Return(time.Unix(1006, 0))
	existenceCache.Add(digest.NewSetBuilder(0).
		Add(digests[2]).
		Build())
	clock.EXPECT().Now().Return(time.Unix(1007, 0))
	require.Equal(
		t,
		digests[0].ToSingletonSet(),
		existenceCache.RemoveExisting(allDigests),
	)

	// digests[1] was inserted at t = 1003, so it should disappear
	// after t = 1063.
	clock.EXPECT().Now().Return(time.Unix(1063, 0))
	require.Equal(
		t,
		digest.NewSetBuilder(0).
			Add(digests[0]).
			Build(),
		existenceCache.RemoveExisting(allDigests),
	)
	clock.EXPECT().Now().Return(time.Unix(1063, 1))
	require.Equal(
		t,
		digest.NewSetBuilder(0).
			Add(digests[0]).
			Add(digests[1]).
			Build(),
		existenceCache.RemoveExisting(allDigests),
	)

	// digests[2] was inserted at t = 1006, so it should disappear
	// after t = 1066.
	clock.EXPECT().Now().Return(time.Unix(1066, 0))
	require.Equal(
		t,
		digest.NewSetBuilder(0).
			Add(digests[0]).
			Add(digests[1]).
			Build(),
		existenceCache.RemoveExisting(allDigests),
	)
	clock.EXPECT().Now().Return(time.Unix(1066, 1))
	require.Equal(
		t,
		allDigests,
		existenceCache.RemoveExisting(allDigests),
	)
}

func TestExistenceCacheNonPositiveCacheSize(t *testing.T) {
	// Direct constructors can disable caching. A nil eviction set
	// verifies that adding digests never touches the cache, as a
	// non-positive cache size would otherwise cause the eviction loop
	// in Add to operate on an empty eviction set and panic.
	for _, cacheSize := range []int{0, -1} {
		t.Run(fmt.Sprint(cacheSize), func(t *testing.T) {
			existenceCache := digest.NewExistenceCache(clock.SystemClock, digest.KeyWithoutInstance, cacheSize, time.Minute, nil)
			d := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "d41d8cd98f00b204e9800998ecf8427e", 5)
			require.NotPanics(t, func() {
				existenceCache.Add(d.ToSingletonSet())
			})
			// Nothing is cached, so RemoveExisting returns the input
			// digests unchanged.
			require.Equal(t, d.ToSingletonSet(), existenceCache.RemoveExisting(d.ToSingletonSet()))
		})
	}
}

func TestExistenceCacheEviction(t *testing.T) {
	// Ensure that a full cache evicts the least recently used entry
	// without panicking. This exercises Peek() and Remove() on a
	// non-empty eviction set with a strictly positive cache size,
	// guarding against regressions in the eviction loop now that
	// Add skips caching entirely for non-positive sizes.
	existenceCache := digest.NewExistenceCache(clock.SystemClock, digest.KeyWithoutInstance, 2, time.Minute, eviction.NewLRUSet[string]())

	digests := []digest.Digest{
		digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "d41d8cd98f00b204e9800998ecf8427e", 5),
		digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "6fc422233a40a75a1f028e11c3cd1140", 7),
		digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "ebbbb099e9d2f7892d97ab3640ae8283", 9),
	}
	allDigests := digest.NewSetBuilder(0).
		Add(digests[0]).
		Add(digests[1]).
		Add(digests[2]).
		Build()

	// Add digests one at a time, so the insertion order is
	// deterministic regardless of how Set.Items() sorts them. The
	// first inserted (digests[0]) is the least recently used once the
	// cache is full.
	for _, d := range digests {
		d := d
		require.NotPanics(t, func() {
			existenceCache.Add(d.ToSingletonSet())
		})
	}
	// Inserting the third digest evicted the least recently used
	// (digests[0]), so it is no longer cached, while digests[1] and
	// digests[2] are.
	require.Equal(
		t,
		digest.NewSetBuilder(0).
			Add(digests[0]).
			Build(),
		existenceCache.RemoveExisting(allDigests),
	)
}
