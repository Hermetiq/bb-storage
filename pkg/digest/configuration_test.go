package digest_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/digest"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	durationpb "google.golang.org/protobuf/types/known/durationpb"
)

func TestNewExistenceCacheFromConfigurationCacheSize(t *testing.T) {
	// An omitted cache_size field defaults to zero under proto3
	// semantics. A non-positive value must be rejected at
	// configuration load time, as a value of zero or less would
	// otherwise cause the eviction loop in ExistenceCache.Add to
	// operate on an empty eviction set and panic on the first
	// request carrying at least one digest.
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
			wantError: status.Error(codes.InvalidArgument, "Cache replacement policy: Unknown cache replacement policy"),
		},
	} {
		testCase := testCase
		t.Run(fmt.Sprintf("CacheSize%d", testCase.cacheSize), func(t *testing.T) {
			config := &pb.ExistenceCacheConfiguration{
				CacheSize:     testCase.cacheSize,
				CacheDuration: durationpb.New(time.Minute),
			}
			_, err := digest.NewExistenceCacheFromConfiguration(config, digest.KeyWithoutInstance, "Test")
			testutil.RequireEqualStatus(t, testCase.wantError, err)
		})
	}
}
