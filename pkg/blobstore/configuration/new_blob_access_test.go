package configuration_test

import (
	"math"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

// noopGroup implements program.Group by discarding all routines. It is
// safe for tests that construct non-persistent in-memory backends, as
// those never spawn goroutines through the group.
type noopGroup struct{}

func (noopGroup) Go(routine program.Routine) {}

func parseBlobAccessConfiguration(t *testing.T, jsonText string) *pb.BlobAccessConfiguration {
	t.Helper()
	var config pb.BlobAccessConfiguration
	require.NoError(t, protojson.Unmarshal([]byte(jsonText), &config))
	return &config
}

func TestNewBlobAccessFromConfiguration_LocalKeyLocationMapAttemptLimits(t *testing.T) {
	creator := configuration.NewCASBlobAccessCreator(nil, 1<<20)

	t.Run("BothOmittedDefaultsToZero", func(t *testing.T) {
		// Both keyLocationMapMaximumGetAttempts and
		// keyLocationMapMaximumPutAttempts are proto3 scalars that
		// unmarshal to 0 when omitted from JSON configuration.
		// This must be rejected at startup, not silently accepted.
		configText := `{
			"local": {
				"keyLocationMapInMemory": { "entries": 13 },
				"oldBlocks": 8,
				"currentBlocks": 24,
				"newBlocks": 3,
				"blocksInMemory": { "blockSizeBytes": 1024 }
			}
		}`
		_, err := configuration.NewBlobAccessFromConfiguration(
			noopGroup{}, parseBlobAccessConfiguration(t, configText), creator)
		testutil.RequireEqualStatus(t,
			status.Error(codes.InvalidArgument, "Maximum get attempts must be positive"),
			err)
	})

	t.Run("GetAttemptsZeroPutAttemptsValid", func(t *testing.T) {
		configText := `{
			"local": {
				"keyLocationMapInMemory": { "entries": 13 },
				"keyLocationMapMaximumPutAttempts": 64,
				"oldBlocks": 8,
				"currentBlocks": 24,
				"newBlocks": 3,
				"blocksInMemory": { "blockSizeBytes": 1024 }
			}
		}`
		_, err := configuration.NewBlobAccessFromConfiguration(
			noopGroup{}, parseBlobAccessConfiguration(t, configText), creator)
		testutil.RequireEqualStatus(t,
			status.Error(codes.InvalidArgument, "Maximum get attempts must be positive"),
			err)
	})

	t.Run("GetAttemptsValidPutAttemptsZero", func(t *testing.T) {
		configText := `{
			"local": {
				"keyLocationMapInMemory": { "entries": 13 },
				"keyLocationMapMaximumGetAttempts": 16,
				"oldBlocks": 8,
				"currentBlocks": 24,
				"newBlocks": 3,
				"blocksInMemory": { "blockSizeBytes": 1024 }
			}
		}`
		_, err := configuration.NewBlobAccessFromConfiguration(
			noopGroup{}, parseBlobAccessConfiguration(t, configText), creator)
		testutil.RequireEqualStatus(t,
			status.Error(codes.InvalidArgument, "Maximum put attempts must be positive"),
			err)
	})

	t.Run("PutAttemptsNegative", func(t *testing.T) {
		// int64 field can hold negative values from JSON.
		configText := `{
			"local": {
				"keyLocationMapInMemory": { "entries": 13 },
				"keyLocationMapMaximumGetAttempts": 16,
				"keyLocationMapMaximumPutAttempts": -1,
				"oldBlocks": 8,
				"currentBlocks": 24,
				"newBlocks": 3,
				"blocksInMemory": { "blockSizeBytes": 1024 }
			}
		}`
		_, err := configuration.NewBlobAccessFromConfiguration(
			noopGroup{}, parseBlobAccessConfiguration(t, configText), creator)
		testutil.RequireEqualStatus(t,
			status.Error(codes.InvalidArgument, "Maximum put attempts must be positive"),
			err)
	})

	t.Run("PutAttemptsExceedsCounter", func(t *testing.T) {
		config := &pb.BlobAccessConfiguration{
			Backend: &pb.BlobAccessConfiguration_Local{
				Local: &pb.LocalBlobAccessConfiguration{
					KeyLocationMapMaximumGetAttempts: 16,
					KeyLocationMapMaximumPutAttempts: math.MaxInt64,
				},
			},
		}
		_, err := configuration.NewBlobAccessFromConfiguration(noopGroup{}, config, creator)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum put attempts exceeds the supported range"), err)
	})

	t.Run("BothValid", func(t *testing.T) {
		// A fully valid in-memory local backend with both
		// attempt limits set to recommended values must succeed.
		configText := `{
			"local": {
				"keyLocationMapInMemory": { "entries": 13 },
				"keyLocationMapMaximumGetAttempts": 16,
				"keyLocationMapMaximumPutAttempts": 64,
				"oldBlocks": 8,
				"currentBlocks": 24,
				"newBlocks": 3,
				"blocksInMemory": { "blockSizeBytes": 1024 }
			}
		}`
		info, err := configuration.NewBlobAccessFromConfiguration(
			noopGroup{}, parseBlobAccessConfiguration(t, configText), creator)
		require.NoError(t, err)
		require.NotNil(t, info.BlobAccess)
	})
}

func TestNewBlobAccessFromConfiguration_LocalKeyLocationMapAttemptLimitsNonCAS(t *testing.T) {
	// The validation is not specific to the CAS creator; the AC
	// creator must enforce the same rule. Use a minimal config
	// that omits both attempt limits.
	creator := configuration.NewACBlobAccessCreator(nil, nil, 1<<20)
	configText := `{
		"local": {
			"keyLocationMapInMemory": { "entries": 13 },
			"oldBlocks": 8,
			"currentBlocks": 24,
			"newBlocks": 1,
			"blocksInMemory": { "blockSizeBytes": 1024 }
		}
	}`
	_, err := configuration.NewBlobAccessFromConfiguration(
		noopGroup{}, parseBlobAccessConfiguration(t, configText), creator)
	testutil.RequireEqualStatus(t,
		status.Error(codes.InvalidArgument, "Maximum get attempts must be positive"),
		err)
}

func TestNewBlobAccessFromConfiguration_LocalKeyLocationMapAttemptLimitsInsideSharding(t *testing.T) {
	// A local backend nested inside a sharding backend must also
	// be validated. The error must propagate through
	// NewNestedBlobAccess.
	creator := configuration.NewCASBlobAccessCreator(nil, 1<<20)
	configText := `{
		"sharding": {
			"shards": {
				"0": {
					"weight": 1,
					"backend": {
						"local": {
							"keyLocationMapInMemory": { "entries": 13 },
							"oldBlocks": 8,
							"currentBlocks": 24,
							"newBlocks": 3,
							"blocksInMemory": { "blockSizeBytes": 1024 }
						}
					}
				}
			}
		}
	}`
	_, err := configuration.NewBlobAccessFromConfiguration(
		noopGroup{}, parseBlobAccessConfiguration(t, configText), creator)
	require.Error(t, err)
	st := status.Convert(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
	require.Contains(t, st.Message(), "Maximum get attempts must be positive")
}
