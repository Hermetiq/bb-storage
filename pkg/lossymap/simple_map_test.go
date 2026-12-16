package lossymap_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/eviction"
	"github.com/buildbarn/bb-storage/pkg/lossymap"
	digestpb "github.com/buildbarn/bb-storage/pkg/proto/configuration/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	durationpb "google.golang.org/protobuf/types/known/durationpb"
)

func TestNewSimpleMapFromConfigurationCacheSize(t *testing.T) {
	// An omitted cache_size field defaults to zero under proto3
	// semantics. A non-positive value must be rejected at
	// configuration load time, as a value of zero or less would
	// otherwise cause the eviction loop in simpleMap.Put to
	// operate on an empty eviction set and panic on the first
	// insertion of a key.
	for _, testCase := range []struct {
		cacheSize int64
		wantError error
	}{
		{
			cacheSize: -1,
			wantError: status.Error(codes.InvalidArgument, "cache_size must be greater than zero"),
		},
		{
			cacheSize: 0,
			wantError: status.Error(codes.InvalidArgument, "cache_size must be greater than zero"),
		},
		{
			// A strictly positive value passes the cache size
			// validation and proceeds to subsequent checks, where
			// it fails because no cache replacement policy is set.
			cacheSize: 1,
			wantError: status.Error(codes.InvalidArgument, "Failed to create eviction set: Unknown cache replacement policy"),
		},
	} {
		testCase := testCase
		t.Run(fmt.Sprintf("CacheSize%d", testCase.cacheSize), func(t *testing.T) {
			config := &digestpb.ExistenceCacheConfiguration{
				CacheSize:     testCase.cacheSize,
				CacheDuration: durationpb.New(time.Minute),
			}
			_, err := lossymap.NewSimpleMapFromConfiguration[string, int](config, "Test")
			testutil.RequireEqualStatus(t, testCase.wantError, err)
		})
	}
}

func TestSimpleMapNonPositiveMaxItems(t *testing.T) {
	// Direct constructors can disable caching. A nil eviction set
	// verifies that putting keys never touches the cache, as a
	// non-positive maximum size would otherwise cause the eviction
	// loop in Put to operate on an empty eviction set and panic.
	now := time.Unix(1000, 0)
	for _, maxItems := range []int{0, -1} {
		t.Run(fmt.Sprint(maxItems), func(t *testing.T) {
			m := lossymap.NewSimpleMap[string, int](nil, maxItems, time.Minute)
			require.NotPanics(t, func() {
				m.Put("a", 1, now)
				m.Put("b", 2, now)
			})
			// Nothing is cached, so Get returns NotFound.
			_, err := m.Get("a", now)
			testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "Key not found"), err)
		})
	}
}

func TestSimpleMapEviction(t *testing.T) {
	// Ensure that a full cache evicts the least recently used entry
	// without panicking. This exercises Peek() and Remove() on a
	// non-empty eviction set with a strictly positive cache size,
	// guarding against regressions in the eviction loop now that
	// Put skips caching entirely for non-positive sizes.
	m := lossymap.NewSimpleMap[string, int](eviction.NewLRUSet[string](), 2, time.Minute)
	now := time.Unix(1000, 0)
	require.NoError(t, m.Put("a", 1, now))
	require.NoError(t, m.Put("b", 2, now))
	// Inserting a third key evicts the least recently used ("a").
	var err error
	require.NotPanics(t, func() {
		err = m.Put("c", 3, now)
	})
	require.NoError(t, err)
	_, err = m.Get("a", now)
	testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "Key not found"), err)
	value, err := m.Get("c", now)
	require.NoError(t, err)
	require.Equal(t, 3, value)
}
