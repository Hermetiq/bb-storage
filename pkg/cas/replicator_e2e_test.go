package cas_test

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	blobstore_configuration "github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	lossymap_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/lossymap"
	"github.com/stretchr/testify/require"
)

// TestReplicatorEndToEndThroughConfiguration is an integration test that
// exercises bb_copy's actual code path:
//
//   - Source and sink CAS backends are constructed through
//     blobstore_configuration.NewCASFromConfiguration, exactly as
//     cmd/bb_copy/main.go does.
//   - The local backends and the chunkmappingvalidating wrapper are
//     wired up by the production configuration code.
//   - A 100 KiB blob is uploaded into the source through the real
//     cas.ReaderPutter (real RepMaxCDC chunker).
//   - cas.NewReplicator is constructed exactly as in bb_copy and run.
//   - The blob is read back from the sink through cas.GetReader and
//     cas.ReadBlobAt, and the bytes match.
//
// This corresponds to Procedure 1 in the test plan (bb_copy
// end-to-end), driven in-process so it runs as a unit test. It
// exercises the same code path that bb_copy executes when copying
// between two independently configured CAS backends.
func TestReplicatorEndToEndThroughConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name               string
		sourceMin, sinkMin uint64
	}{
		{name: "MismatchedParams", sourceMin: 4096, sinkMin: 64},
		{name: "MatchingParams", sourceMin: 4096, sinkMin: 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			sourceCAS := newCASFromConfiguration(t, tc.sourceMin)
			sinkCAS := newCASFromConfiguration(t, tc.sinkMin)

			// Replicator configured exactly as in
			// cmd/bb_copy/main.go.
			replicator := cas.NewReplicator(
				cas.NewReaderPutter(sinkCAS.ChunkStorage, sinkCAS.ChunkMappingStorage),
				sourceCAS.ReadInfo.ChunkBytesReader,
				sourceCAS.ChunkMappingStorage,
				sourceCAS.ReadInfo.ChunkMappingFetcher,
				sourceCAS.ReadInfo.CDCParametersFetcher,
				sinkCAS.ChunkStorage,
				sinkCAS.ChunkMappingStorage,
				sinkCAS.ReadInfo.CDCParametersFetcher,
				digest.EmptyInstanceName,
			)

			// Generate a 100 KiB blob and store it in the source
			// through the real ReaderPutter, using the source's
			// actual CDC parameters (which the source CAS
			// advertises through capabilities).
			data := make([]byte, 100000)
			rand.New(rand.NewSource(42)).Read(data)
			fn := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
			gen := fn.NewGenerator(int64(len(data)))
			_, err := gen.Write(data)
			require.NoError(t, err)
			blobDigest := gen.Sum()

			sourceParams, err := sourceCAS.ReadInfo.CDCParametersFetcher.FetchCDCParameters(ctx, digest.EmptyInstanceName)
			require.NoError(t, err)
			require.NoError(t,
				cas.NewReaderPutter(sourceCAS.ChunkStorage, sourceCAS.ChunkMappingStorage).
					PutReader(ctx, blobDigest, bytes.NewReader(data), sourceParams),
				"Failed to seed source CAS with the test blob")

			// Replicate from source to sink.
			require.NoError(t, replicator.Replicate(ctx, blobDigest.ToSingletonSet()),
				"Replicate failed between independently configured CAS backends")

			// Read back from the sink through the sink's full
			// read path (CS+CMS+chunkmappingvalidating wrapper).
			sinkParams, err := sinkCAS.ReadInfo.CDCParametersFetcher.FetchCDCParameters(ctx, digest.EmptyInstanceName)
			require.NoError(t, err)
			reader, err := cas.GetReader(ctx,
				sinkCAS.ReadInfo.ChunkBytesReader,
				sinkCAS.ReadInfo.ChunkMappingFetcher,
				sinkParams, blobDigest, 0)
			require.NoError(t, err, "Reading the replicated blob from the sink failed")
			got, err := io.ReadAll(reader)
			require.NoError(t, err)
			require.Equal(t, data, got, "Sink bytes must match source bytes after replication")

			// Random-access read at offset 4096.
			buf := make([]byte, 256)
			n, err := cas.ReadBlobAt(ctx,
				sinkCAS.ReadInfo.ChunkBytesReader,
				sinkCAS.ReadInfo.ChunkMappingFetcher,
				sinkParams, blobDigest, buf, 4096)
			require.NoError(t, err)
			require.Equal(t, 256, n)
			require.Equal(t, data[4096:4096+256], buf, "Random-access read at offset 4096 must match")
		})
	}
}

// newCASFromConfiguration builds an in-process CAS through the
// production blobstore_configuration.NewCASFromConfiguration code path,
// mirroring what bb_copy does at startup. The CAS uses an in-memory
// local Chunk Storage advertising the provided MinChunkSizeBytes, and a
// Chunk Mapping Storage that's an in-memory local backend wrapped in
// chunkmappingvalidating (the production-standard topology).
func newCASFromConfiguration(t *testing.T, minChunkSizeBytes uint64) blobstore_configuration.ContentAddressableStorageInfo {
	t.Helper()

	// A minimal gRPC client factory is required by
	// NewCASFromConfiguration even though our configuration never
	// uses a grpc backend; an empty one mirrors what bb_copy passes
	// when no remote backends are used.
	grpcClientFactory := grpc.NewBaseClientFactory(grpc.BaseClientDialer, nil, nil, nil)

	// The key-location map and blocks are in-memory. Block size of
	// 1 MiB is more than enough to hold our test data.
	blockSize := int64(1 << 20)
	keyLocationMap := &lossymap_pb.HashMapConfiguration{
		Backend: &lossymap_pb.HashMapConfiguration_InMemory_{
			InMemory: &lossymap_pb.HashMapConfiguration_InMemory{Entries: 1 << 14},
		},
		MaximumGetAttempts: 16,
		MaximumPutAttempts: 64,
	}
	localCS := &pb.LocalBlobAccessConfiguration{
		KeyLocationMap: keyLocationMap,
		OldBlocks:      1,
		CurrentBlocks:  1,
		NewBlocks:      1,
		BlocksBackend: &pb.LocalBlobAccessConfiguration_BlocksInMemory_{
			BlocksInMemory: &pb.LocalBlobAccessConfiguration_BlocksInMemory{BlockSizeBytes: blockSize},
		},
		ChunkingParameters: &remoteexecution.RepMaxCdcParams{
			MinChunkSizeBytes: minChunkSizeBytes,
			HorizonSizeBytes:  8 * minChunkSizeBytes,
		},
	}
	localCMS := &pb.LocalBlobAccessConfiguration{
		KeyLocationMap: keyLocationMap,
		OldBlocks:      1,
		CurrentBlocks:  1,
		NewBlocks:      1,
		BlocksBackend: &pb.LocalBlobAccessConfiguration_BlocksInMemory_{
			BlocksInMemory: &pb.LocalBlobAccessConfiguration_BlocksInMemory{BlockSizeBytes: blockSize},
		},
	}

	casCfg := &pb.ContentAddressableStorageConfiguration{
		ChunkStorage: &pb.BlobAccessConfiguration{
			Backend: &pb.BlobAccessConfiguration_Local{Local: localCS},
		},
		ChunkMappingStorage: &pb.BlobAccessConfiguration{
			Backend: &pb.BlobAccessConfiguration_ChunkMappingValidating{
				ChunkMappingValidating: &pb.ChunkMappingValidatingBlobAccessConfiguration{
					Backend: &pb.BlobAccessConfiguration{
						Backend: &pb.BlobAccessConfiguration_Local{Local: localCMS},
					},
				},
			},
		},
	}

	// NewCASFromConfiguration only uses the group to spawn goroutines
	// for gRPC backend connections; our backends are fully in-memory.
	// We pass a no-op group that panics if invoked, so we'd notice if
	// a future change started relying on background goroutines.
	info, err := blobstore_configuration.NewCASFromConfiguration(noopGroup{}, casCfg, grpcClientFactory, 4<<20)
	require.NoError(t, err, "NewCASFromConfiguration for an in-memory CAS failed")
	return info
}

// noopGroup is a program.Group that does not schedule goroutines. It is
// safe to pass to NewCASFromConfiguration as long as no configured
// backend needs to schedule background goroutines (e.g., a gRPC client
// connection that spawns I/O goroutines). Calling Go panics, surfacing
// any future need to use a real program.Group.
type noopGroup struct{}

func (noopGroup) Go(routine program.Routine) {
	panic("noopGroup.Go invoked: NewCASFromConfiguration started a background goroutine; update the test to use a real program.Group")
}
