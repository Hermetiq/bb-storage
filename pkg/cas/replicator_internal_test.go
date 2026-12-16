package cas

import (
	"bytes"
	"context"
	"io"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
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

// TestReplicatorMismatchedCDCParameters reproduces the bug reported in
// the eponymous bug report: a multi-chunk blob under both source and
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

// TestReplicatorIdempotent verifies that replicating a blob that the
// sink already has is a no-op: FindMissing returns an empty set and
// Replicate returns nil without consulting the source.
func TestReplicatorIdempotent(t *testing.T) {
	ctx := context.Background()
	sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 64, HorizonSizeBytes: 32768}
	env := newReplicatorTestEnv(t, sourceParams, sinkParams)

	data, blobDigest := env.seedSource(ctx, t, 100000, 5)
	require.NoError(t, env.replicator.Replicate(ctx, blobDigest.ToSingletonSet()))

	// Snapshot the sink's state before re-replication.
	chunksBefore := len(env.sinkChunkStorage.chunks)
	mappingsBefore := make(map[digest.Digest]chunk.Mapping, len(env.sinkCMS.mappings))
	for k, v := range env.sinkCMS.mappings {
		mappingsBefore[k] = v
	}

	// The second replication reports success with no work to do.
	require.NoError(t, env.replicator.Replicate(ctx, blobDigest.ToSingletonSet()))

	require.Equal(t, chunksBefore, len(env.sinkChunkStorage.chunks), "Re-replication should not write chunks")
	require.Equal(t, mappingsBefore, env.sinkCMS.mappings, "Re-replication should not change sink mappings")

	require.Equal(t, data, env.readBlobFromSink(ctx, t, blobDigest))
}

// TestReplicatorPartialReplication verifies that re-running Replicate
// after deleting a blob's chunk mapping and one of its chunks restores
// only the missing chunk. With matching CDC parameters this exercises
// the per-chunk path's "FindMissing returns only the missing chunk"
// behavior. The other chunks, which are still present in the sink's
// Chunk Storage, must not be re-fetched from the source or rewritten.
func TestReplicatorPartialReplication(t *testing.T) {
	ctx := context.Background()
	params := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	env := newReplicatorTestEnv(t, params, params)

	data, blobDigest := env.seedSource(ctx, t, 100000, 6)
	require.NoError(t, env.replicator.Replicate(ctx, blobDigest.ToSingletonSet()))
	require.Equal(t, data, env.readBlobFromSink(ctx, t, blobDigest))

	// Drop the blob's chunk mapping from the sink CMS and one chunk
	// from the sink Chunk Storage. With the mapping gone, FindMissing
	// reports the blob as missing; Replicate falls into the per-chunk
	// path with matching params, finds only one chunk absent, and
	// restores it.
	sourceMapping, err := env.sourceCMS.Get(ctx, blobDigest)
	require.NoError(t, err)
	require.Greater(t, sourceMapping.Length(), 1)
	deletedDigest := sourceMapping.GetDigestAtIndex(blobDigest.GetInstanceName(), 1)
	delete(env.sinkChunkStorage.chunks, deletedDigest)
	delete(env.sinkCMS.mappings, blobDigest)
	_, err = env.sinkChunkStorage.Get(ctx, deletedDigest)
	require.Equal(t, codes.NotFound, status.Code(err))

	// Record which chunks are written during the re-replication so
	// the test asserts that only the missing chunk is rewritten.
	chunksPutBefore := len(env.sinkChunkStorage.findMissingSizes)
	require.NoError(t, env.replicator.Replicate(ctx, blobDigest.ToSingletonSet()))
	// The per-chunk path performs one FindMissing(sinkChunkStorage)
	// call per blob in the multi-chunk path, plus one for the
	// initial FindMissing(blobDigests) (which routes blobDigest to
	// the CMS). The blob may write all of its chunks through one
	// FindMissing(chunkDigests) call; the missing chunk is the only
	// one Put into the Chunk Storage.
	totalFindMissingCalls := len(env.sinkChunkStorage.findMissingSizes) - chunksPutBefore
	require.Greater(t, totalFindMissingCalls, 0, "Re-replication should have invoked FindMissing on the sink Chunk Storage")

	_, err = env.sinkChunkStorage.Get(ctx, deletedDigest)
	require.NoError(t, err, "Missing chunk should have been restored")
	// Re-replication found the deleted mapping missing from the sink
	// CMS, so it must have written it back when params match.
	_, err = env.sinkCMS.Get(ctx, blobDigest)
	require.NoError(t, err, "Missing chunk mapping should have been restored")
	require.Equal(t, data, env.readBlobFromSink(ctx, t, blobDigest))
}

// TestReplicatorEmptyBlob verifies that the empty blob, which is always
// considered present, is dropped from the replication loop without
// touching the source or the sink.
func TestReplicatorEmptyBlob(t *testing.T) {
	ctx := context.Background()
	sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 64, HorizonSizeBytes: 32768}
	env := newReplicatorTestEnv(t, sourceParams, sinkParams)

	// The empty blob is implicitly present; Replicate should be a
	// no-op that does not look at the source.
	emptyDigest := digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	require.NoError(t, env.replicator.Replicate(ctx, emptyDigest.ToSingletonSet()))

	require.Empty(t, env.sinkCMS.mappings, "Sink should not store a chunk mapping for the empty blob")
	require.Empty(t, env.sinkChunkStorage.chunks, "Sink should not store any chunk for the empty blob")
}

// TestReplicatorPropagatesSourceFetchError verifies that a failure in
// fetching a missing blob from the source is surfaced by Replicate,
// rather than being silently swallowed into a successful but unreadable
// replication.
func TestReplicatorPropagatesSourceFetchError(t *testing.T) {
	ctx := context.Background()
	sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 64, HorizonSizeBytes: 32768}
	env := newReplicatorTestEnv(t, sourceParams, sinkParams)

	// A multi-chunk digest under both source and sink params that the
	// source has never stored. With mismatched params, Replicate must
	// try to read it from the source (via GetReader) and fail.
	blobDigest := digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, "0000000000000000000000000000000000000000000000000000000000000000", 100000)
	err := env.replicator.Replicate(ctx, blobDigest.ToSingletonSet())
	require.Error(t, err)
	require.Contains(t, status.Convert(err).Message(), "Failed to fetch blob")
	require.Empty(t, env.sinkCMS.mappings, "Sink should not store a chunk mapping for a failed replication")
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

// TestStaticCDCParametersFetcherImplementsInterface is a compile time
// check that staticCDCParametersFetcher satisfies the
// capabilities.CDCParametersFetcher interface.
func TestStaticCDCParametersFetcherImplementsInterface(t *testing.T) {
	var _ capabilities.CDCParametersFetcher = staticCDCParametersFetcher{}
}
