package cas

import (
	"bytes"
	"context"
	"io"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// staticCDCParametersFetcher returns a fixed set of CDC parameters. It is
// used by replicator tests that need to control the source and sink CDC
// parameters independently.
type staticCDCParametersFetcher struct {
	params *remoteexecution.RepMaxCdcParams
}

func (f staticCDCParametersFetcher) FetchCDCParameters(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.RepMaxCdcParams, error) {
	return f.params, nil
}

// replicatorTestEnv wires up a real source and sink CAS, backed by
// in-memory fakes, that exercise the Replicator end to end without
// mocking its collaborators.
type replicatorTestEnv struct {
	replicator Replicator

	sourceChunkStorage *fakeChunkStorage
	sourceCMS          *fakeChunkMappingStorage

	sinkChunkStorage *fakeChunkStorage
	sinkCMS          *fakeChunkMappingStorage

	sinkChunkBytesReader reader.Reader[[]byte]
	sinkFetcher          chunk.MappingFetcher

	sourceParams *remoteexecution.RepMaxCdcParams
	sinkParams   *remoteexecution.RepMaxCdcParams
}

// newReplicatorTestEnv builds an end-to-end replicator test
// environment. The source is preconfigured with the given CDC
// parameters. The sink is built with the given CDC parameters.
func newReplicatorTestEnv(t *testing.T, sourceParams, sinkParams *remoteexecution.RepMaxCdcParams) *replicatorTestEnv {
	t.Helper()

	sourceChunkStorage := newFakeChunkStorage()
	sourceCMS := &fakeChunkMappingStorage{chunkStorage: sourceChunkStorage, mappings: map[digest.Digest]chunk.Mapping{}}
	sourceChunkBytesReader := NewChunkBytesReader(sourceChunkStorage)
	sourceFetcher := blobstore.NewBlobAccessMappingFetcher(sourceCMS)

	sinkChunkStorage := newFakeChunkStorage()
	sinkCMS := &fakeChunkMappingStorage{chunkStorage: sinkChunkStorage, mappings: map[digest.Digest]chunk.Mapping{}}
	sinkChunkBytesReader := NewChunkBytesReader(sinkChunkStorage)
	sinkFetcher := blobstore.NewBlobAccessMappingFetcher(sinkCMS)
	sinkReaderPutter := NewReaderPutter(sinkChunkStorage, sinkCMS)

	instanceName := digest.EmptyInstanceName
	r := NewReplicator(
		sinkReaderPutter,
		sourceChunkBytesReader,
		sourceCMS,
		sourceFetcher,
		staticCDCParametersFetcher{params: sourceParams},
		sinkChunkStorage,
		sinkCMS,
		staticCDCParametersFetcher{params: sinkParams},
		instanceName,
	)
	return &replicatorTestEnv{
		replicator:           r,
		sourceChunkStorage:   sourceChunkStorage,
		sourceCMS:            sourceCMS,
		sinkChunkStorage:     sinkChunkStorage,
		sinkCMS:              sinkCMS,
		sinkChunkBytesReader: sinkChunkBytesReader,
		sinkFetcher:          sinkFetcher,
		sourceParams:         sourceParams,
		sinkParams:           sinkParams,
	}
}

// seedSource writes a blob into the source CAS, decomposing it under
// the source's CDC parameters. The returned slice is the blob's
// original bytes, for use in assertions on the sink side.
func (env *replicatorTestEnv) seedSource(ctx context.Context, t *testing.T, sizeBytes int, seed int64) ([]byte, digest.Digest) {
	t.Helper()
	data, d := newTestBlob(t, sizeBytes, seed)
	require.NoError(t, NewReaderPutter(env.sourceChunkStorage, env.sourceCMS).PutReader(ctx, d, bytes.NewReader(data), env.sourceParams))
	return data, d
}

// readBlobFromSink reads a blob back from the sink, applying the sink's
// CDC parameters and the sink's chunk mapping fetcher. It returns the
// full blob bytes.
func (env *replicatorTestEnv) readBlobFromSink(ctx context.Context, t *testing.T, blobDigest digest.Digest) []byte {
	t.Helper()
	r, err := GetReader(ctx, env.sinkChunkBytesReader, env.sinkFetcher, env.sinkParams, blobDigest, 0)
	require.NoError(t, err, "Reading the replicated blob from the sink failed")
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	return data
}

// TestReplicatorMismatchedCDCParameters is a regression test: a multi-chunk blob under both source and
// sink CDC parameters, with a smaller sink MinChunkSizeBytes, was
// replicated by storing the source's chunk mapping verbatim into the
// sink CMS, even though the sink had re-chunked the source's chunks
// into smaller chunks plus nested mappings. Reads from the sink then
// failed with NotFound.
//
// The fix routes multi-chunk replication through the streaming path
// when source and sink CDC parameters differ, so the sink chunks the
// blob under its own parameters and produces its own canonical mapping.
func TestReplicatorMismatchedCDCParameters(t *testing.T) {
	ctx := context.Background()
	sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 64, HorizonSizeBytes: 32768}
	env := newReplicatorTestEnv(t, sourceParams, sinkParams)

	// 100 KiB blob: multi-chunk under both source and sink params,
	// with every source chunk >= 2*sinkMin (the bug condition).
	data, blobDigest := env.seedSource(ctx, t, 100000, 1)
	require.NoError(t, env.replicator.Replicate(ctx, blobDigest.ToSingletonSet()))

	// Every source chunk digest must NOT be a plain chunk in the
	// sink's Chunk Storage: had the bug stayed, the sink would have
	// stored nested mappings for them, and the top-level mapping
	// would have failed to resolve.
	sourceMapping, err := env.sourceCMS.Get(ctx, blobDigest)
	require.NoError(t, err)
	require.Greater(t, sourceMapping.Length(), 1, "Test data must be multi-chunk on the source")
	for _, chunkDigest := range sourceMapping.GetDigests(blobDigest.GetInstanceName()) {
		_, chunkErr := env.sinkChunkStorage.Get(ctx, chunkDigest)
		require.Equal(t, codes.NotFound, status.Code(chunkErr),
			"Source chunk %s should not be present as a plain chunk in the sink Chunk Storage "+
				"(it is meant to be re-chunked by the sink under the sink's CDC parameters); got err=%v",
			chunkDigest, chunkErr)
	}

	// The replicated blob must be readable from the sink and match
	// the original bytes. Before the fix this read returned NotFound.
	require.Equal(t, data, env.readBlobFromSink(ctx, t, blobDigest))
}

// TestReplicatorMatchingCDCParameters is the control for
// TestReplicatorMismatchedCDCParameters: when source and sink share CDC
// parameters, the source's chunk mapping is canonical for the sink, so
// the per-chunk replication path is used (and remains correct). This
// test guards against a regression that would route every multi-chunk
// replication through the streaming path, removing the
// already-present-chunk optimization.
func TestReplicatorMatchingCDCParameters(t *testing.T) {
	ctx := context.Background()
	params := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	env := newReplicatorTestEnv(t, params, params)

	// 100 KiB blob: multi-chunk under the shared params.
	data, blobDigest := env.seedSource(ctx, t, 100000, 3)
	require.NoError(t, env.replicator.Replicate(ctx, blobDigest.ToSingletonSet()))
	require.Equal(t, data, env.readBlobFromSink(ctx, t, blobDigest))

	// The per-chunk path must store the source's chunks verbatim as
	// plain chunks in the sink's Chunk Storage, and the source's
	// mapping verbatim in the sink's CMS.
	sourceMapping, err := env.sourceCMS.Get(ctx, blobDigest)
	require.NoError(t, err)
	for _, chunkDigest := range sourceMapping.GetDigests(blobDigest.GetInstanceName()) {
		_, err := env.sinkChunkStorage.Get(ctx, chunkDigest)
		require.NoError(t, err, "Source chunk %s should be present as a plain chunk in the sink Chunk Storage", chunkDigest)
	}
	sinkMapping, err := env.sinkCMS.Get(ctx, blobDigest)
	require.NoError(t, err)
	require.True(t, sinkMapping.Equals(sourceMapping))
	require.True(t, sinkMapping.IsValidated(), "Sink mapping should carry the source's validation flag when params match")
}

// TestReplicatorSingleChunk exercises the single-chunk branch on both
// matching and mismatched CDC parameters. Single-chunk blobs are always
// streamed through PutReader and must always be readable from the
// sink.
func TestReplicatorSingleChunk(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sourceMin uint64
		sinkMin   uint64
	}{
		{name: "MatchingParams", sourceMin: 4096, sinkMin: 4096},
		{name: "MismatchedParams", sourceMin: 4096, sinkMin: 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: tc.sourceMin, HorizonSizeBytes: 32768}
			sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: tc.sinkMin, HorizonSizeBytes: 32768}
			env := newReplicatorTestEnv(t, sourceParams, sinkParams)

			// A blob shorter than 2*srcMin and 2*sinkMin: single-chunk
			// on both sides.
			data, blobDigest := env.seedSource(ctx, t, 64, 4)
			require.NoError(t, env.replicator.Replicate(ctx, blobDigest.ToSingletonSet()))
			require.Equal(t, data, env.readBlobFromSink(ctx, t, blobDigest))

			// No chunk mapping should have been stored in either the
			// source or the sink, as the blob fits in a single chunk
			// on both sides.
			require.Empty(t, env.sinkCMS.mappings, "Sink should not store a chunk mapping for a single-chunk blob")
		})
	}
}

// TestReplicatorMismatchedHorizon exercises the case where the
// parameters differ only in HorizonSizeBytes. The replicator must still
// route through the streaming path, because the canonical mappings
// produced under two different horizons need not be the same.
func TestReplicatorMismatchedHorizon(t *testing.T) {
	ctx := context.Background()
	sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 4096}
	sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	env := newReplicatorTestEnv(t, sourceParams, sinkParams)

	data, blobDigest := env.seedSource(ctx, t, 100000, 7)
	require.NoError(t, env.replicator.Replicate(ctx, blobDigest.ToSingletonSet()))
	require.Equal(t, data, env.readBlobFromSink(ctx, t, blobDigest))
}
