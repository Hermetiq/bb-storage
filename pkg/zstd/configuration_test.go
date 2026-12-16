package zstd_test

import (
	"testing"

	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/zstd"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	bb_zstd "github.com/buildbarn/bb-storage/pkg/zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewPoolFromConfiguration_Invalid(t *testing.T) {
	// maximum_encoders and maximum_decoders default to zero under
	// proto3 semantics when omitted. Zero would create a zero-capacity
	// semaphore on which every acquire blocks until the context is
	// cancelled, while a negative value would panic at construction
	// time. Both must be rejected at configuration time instead.
	invalidArgumentStatus := status.Error(codes.InvalidArgument,
		"zstd_pool.maximum_encoders and zstd_pool.maximum_decoders must be greater than zero")

	for _, tc := range []struct {
		name   string
		config *configuration.PoolConfiguration
	}{
		{
			name: "Both omitted (proto3 default zero) with window sizes set",
			config: &configuration.PoolConfiguration{
				EncoderWindowSizeBytes: 32768,
			},
		},
		{
			name: "Zero decoders",
			config: &configuration.PoolConfiguration{
				MaximumEncoders: 2,
				MaximumDecoders: 0,
			},
		},
		{
			name: "Negative encoders",
			config: &configuration.PoolConfiguration{
				MaximumEncoders: -1,
				MaximumDecoders: 2,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, err := bb_zstd.NewPoolFromConfiguration(tc.config)
			require.Nil(t, pool)
			testutil.RequirePrefixedStatus(t, invalidArgumentStatus, err)
		})
	}
}
