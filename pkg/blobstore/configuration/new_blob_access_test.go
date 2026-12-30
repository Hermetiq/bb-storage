package configuration_test

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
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

func TestLocalKeyLocationMapAttemptLimits(t *testing.T) {
	creator := configuration.NewCSBlobAccessCreator(nil, 1<<20)
	const errorPrefix = "Failed to create key-location map: "
	for _, tc := range []struct {
		name    string
		get     uint32
		put     int64
		message string
	}{
		{"BothOmitted", 0, 0, "Maximum get attempts must be positive"},
		{"GetOmitted", 0, 64, "Maximum get attempts must be positive"},
		{"PutOmitted", 16, 0, "Maximum put attempts must be positive"},
		{"NegativePut", 16, -1, "Maximum put attempts must be positive"},
		{"GetExceedsCounter", 256, 64, "Maximum get attempts exceeds the supported range"},
		{"PutExceedsCounter", 16, math.MaxInt64, "Maximum put attempts exceeds the supported range"},
		{"Valid", 16, 64, ""},
		{"MaximumGet", 255, 64, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := parseBlobAccessConfiguration(t, `{
				"local": {
					"keyLocationMap": {"inMemory": {"entries": 13}},
					"oldBlocks": 8,
					"currentBlocks": 24,
					"newBlocks": 3,
					"blocksInMemory": {"blockSizeBytes": 1024}
				}
			}`)
			mapConfig := config.GetLocal().KeyLocationMap
			mapConfig.MaximumGetAttempts = tc.get
			mapConfig.MaximumPutAttempts = tc.put
			info, err := configuration.NewBlobAccessFromConfiguration(noopGroup{}, config, creator)
			if tc.message != "" {
				testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, errorPrefix+tc.message), err)
			} else {
				require.NoError(t, err)
				require.NotNil(t, info.BlobAccess)
			}
		})
	}

	t.Run("NestedActionCacheBeforeOpeningBlockDevice", func(t *testing.T) {
		config := parseBlobAccessConfiguration(t, `{
			"sharding":{"shards":{"0":{"weight":1,"backend":{"local":{
				"keyLocationMap":{"inMemory":{"entries":13}},
				"blocksOnBlockDevice":{}
			}}}}}
		}`)
		_, err := configuration.NewBlobAccessFromConfiguration(noopGroup{}, config, configuration.NewACBlobAccessCreator(nil, nil, 1<<20))
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, errorPrefix+"Maximum get attempts must be positive"), err)
	})
}

func TestLocalKeyLocationMapZeroEntries(t *testing.T) {
	creator := configuration.NewCSBlobAccessCreator(nil, 1<<20)
	const errorPrefix = "Failed to create key-location map: "
	for _, tc := range []struct {
		name   string
		config string
	}{
		{
			"ExplicitZero",
			`{
				"local": {
					"keyLocationMap": {"inMemory": {"entries": 0}, "maximumGetAttempts": 16, "maximumPutAttempts": 64},
					"oldBlocks": 8,
					"currentBlocks": 24,
					"newBlocks": 3,
					"blocksInMemory": {"blockSizeBytes": 1024}
				}
			}`,
		},
		{
			"OmittedEntries",
			`{
				"local": {
					"keyLocationMap": {"inMemory": {}, "maximumGetAttempts": 16, "maximumPutAttempts": 64},
					"oldBlocks": 8,
					"currentBlocks": 24,
					"newBlocks": 3,
					"blocksInMemory": {"blockSizeBytes": 1024}
				}
			}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := parseBlobAccessConfiguration(t, tc.config)
			_, err := configuration.NewBlobAccessFromConfiguration(noopGroup{}, config, creator)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, errorPrefix+"Hash map must have room for at least one record"), err)
		})
	}
}

func TestLocalChunkStorageCapabilities(t *testing.T) {
	// Use the same local store as a read cache and as a standalone
	// backend. Only the latter needs to supply chunking parameters.
	const config = `
local store = {
  keyLocationMap: { inMemory: { entries: 1024 }, maximumGetAttempts: 16, maximumPutAttempts: 64 },
  oldBlocks: 1, currentBlocks: 1, newBlocks: 1,
  blocksInMemory: { blockSizeBytes: 1024 * 1024 },
};
{
  withLabels: {
    labels: { cache: { 'local': store } },
    backend: { demultiplexing: { instanceNamePrefixes: {
      standalone: { backend: { label: 'cache' } },
      cached: { backend: { readCaching: {
        fast: { label: 'cache' },
        slow: { 'local': store { chunkingParameters: { minChunkSizeBytes: 65536, horizonSizeBytes: 524288 } } },
        replicator: { 'local': {} },
      } } },
    } } },
  },
}`
	path := filepath.Join(t.TempDir(), "cs.jsonnet")
	require.NoError(t, os.WriteFile(path, []byte(config), 0o600))
	var cs pb.BlobAccessConfiguration
	require.NoError(t, util.UnmarshalConfigurationFromFile(path, &cs))
	require.NoError(t, program.RunLocal(t.Context(), func(ctx context.Context, _, dependencies program.Group) error {
		info, err := configuration.NewBlobAccessFromConfiguration(dependencies, &cs, configuration.NewCSBlobAccessCreator(nil, 1<<20))
		if err != nil {
			return err
		}

		_, err = info.BlobAccess.GetCapabilities(ctx, util.Must(digest.NewInstanceName("standalone")))
		require.Equal(t, codes.Internal, status.Code(err))
		require.ErrorContains(t, err, "RepMaxCDC")

		caps, err := info.BlobAccess.GetCapabilities(ctx, util.Must(digest.NewInstanceName("cached")))
		require.NoError(t, err)
		require.EqualValues(t, 65536, caps.GetCacheCapabilities().GetRepMaxCdcParams().GetMinChunkSizeBytes())
		return nil
	}))
}
