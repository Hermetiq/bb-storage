package jwt_test

import (
	"fmt"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/jwt"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/jwt"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewAuthorizationHeaderParserFromConfigurationMaximumCacheSize(t *testing.T) {
	// An omitted maximum_cache_size field defaults to zero under
	// proto3 semantics. A non-positive value must be rejected at
	// configuration load time, as a value of zero or less would
	// otherwise cause the eviction loop in ParseAuthorizationHeaders
	// to operate on an empty eviction set and panic on the first
	// request carrying an Authorization header.
	for _, testCase := range []struct {
		maximumCacheSize int32
		wantError        error
	}{
		{
			maximumCacheSize: -1,
			wantError:        status.Error(codes.InvalidArgument, "maximum_cache_size must be greater than zero"),
		},
		{
			maximumCacheSize: 0,
			wantError:        status.Error(codes.InvalidArgument, "maximum_cache_size must be greater than zero"),
		},
		{
			// A strictly positive value must pass the cache
			// size validation and proceed to subsequent
			// checks, where it fails because no JWKS is
			// provided.
			maximumCacheSize: 1,
			wantError:        status.Error(codes.InvalidArgument, "No key type provided"),
		},
	} {
		testCase := testCase
		t.Run(fmt.Sprintf("MaximumCacheSize%d", testCase.maximumCacheSize), func(t *testing.T) {
			config := &configuration.AuthorizationHeaderParserConfiguration{
				MaximumCacheSize: testCase.maximumCacheSize,
			}
			_, err := jwt.NewAuthorizationHeaderParserFromConfiguration(config, nil)
			testutil.RequireEqualStatus(t, testCase.wantError, err)
		})
	}
}
