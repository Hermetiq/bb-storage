package configuration_test

import (
	"context"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

func mustParseBlobAccessConfiguration(t *testing.T, js string) *pb.BlobAccessConfiguration {
	var configuration pb.BlobAccessConfiguration
	require.NoError(t, protojson.Unmarshal([]byte(js), &configuration))
	return &configuration
}

// newBlobAccessFromConfiguration runs a configuration through
// NewBlobAccessFromConfiguration and returns the backend name or error.
func newBlobAccessFromConfiguration[T any](t *testing.T, js string, creator configuration.BlobAccessCreator[T]) error {
	var result error
	require.NoError(t, program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		_, result = configuration.NewBlobAccessFromConfiguration(dependenciesGroup, mustParseBlobAccessConfiguration(t, js), creator)
		return nil
	}))
	return result
}

const replicatedTwoShards = `{
  "sharding": {
    "shards": {
      "a": {"backend": {"error": {"code": 14, "message": "down"}}, "weight": 1, "failureDomain": {"name": "zone-a"}},
      "b": {"backend": {"error": {"code": 14, "message": "down"}}, "weight": 1, "failureDomain": {"name": "zone-b"}}
    },
    "replication": {"backendTimeout": "5s"}
  }
}`

func TestNewBlobAccessFromConfigurationReplication(t *testing.T) {
	t.Run("ContentAddressableStorage", func(t *testing.T) {
		require.NoError(t, newBlobAccessFromConfiguration(t, replicatedTwoShards, configuration.NewCSBlobAccessCreator(nil, 16<<20)))
	})

	t.Run("EveryOtherStoreType", func(t *testing.T) {
		// Each of these creators must implement
		// ReplicationPolicyProvider.
		require.NoError(t, newBlobAccessFromConfiguration(t, replicatedTwoShards, configuration.NewACBlobAccessCreator(nil, nil, 16<<20)))
		require.NoError(t, newBlobAccessFromConfiguration(t, replicatedTwoShards, configuration.NewCMSBlobAccessCreator(nil, nil, nil, nil)))
		require.NoError(t, newBlobAccessFromConfiguration(t, replicatedTwoShards, configuration.NewISCCBlobAccessCreator(nil, 16<<20)))
		require.NoError(t, newBlobAccessFromConfiguration(t, replicatedTwoShards, configuration.NewFSACBlobAccessCreator(nil, 16<<20)))
	})

	t.Run("IndirectContentAddressableStorageIsRefused", func(t *testing.T) {
		err := newBlobAccessFromConfiguration(t, replicatedTwoShards, configuration.NewICASBlobAccessCreator(nil, 16<<20))
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.Contains(t, status.Convert(err).Message(), "does not support replication")
	})

	t.Run("OneShardIsRefused", func(t *testing.T) {
		err := newBlobAccessFromConfiguration(t, `{
		  "sharding": {
		    "shards": {"a": {"backend": {"error": {"code": 14}}, "weight": 1}},
		    "replication": {"backendTimeout": "5s"}
		  }
		}`, configuration.NewCSBlobAccessCreator(nil, 16<<20))
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("MissingBackendTimeoutIsRefused", func(t *testing.T) {
		err := newBlobAccessFromConfiguration(t, `{
		  "sharding": {
		    "shards": {
		      "a": {"backend": {"error": {"code": 14}}, "weight": 1},
		      "b": {"backend": {"error": {"code": 14}}, "weight": 1}
		    },
		    "replication": {}
		  }
		}`, configuration.NewCSBlobAccessCreator(nil, 16<<20))
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})
}
