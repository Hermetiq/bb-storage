package cas_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunkmappingvalidating"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcclients"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcservers"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	"github.com/buildbarn/bb-storage/pkg/digest"
	bb_zstd "github.com/buildbarn/bb-storage/pkg/zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/klauspost/compress/zstd"
)

// TestReplicatorFullRPCRoundTrip is the most end-to-end test in this
// PR's suite. It exercises Bazel-remote-cache-style RPC writes and
// reads against source and sink bb_storage-style gRPC servers, with
// the replicator running in between exactly as bb_copy's main does.
//
// Flow:
//  1. Create a source gRPC server (in-process, bufconn) backed by an
//     in-memory CS+CMS with CDC params {Min:4096, Horizon:32768}.
//  2. Create a sink gRPC server (in-process, bufconn) backed by an
//     in-memory CS+CMS with CDC params {Min:64, Horizon:32768}, the
//     sink CMS wrapped in chunkmappingvalidating (production topology).
//  3. Upload a 100 KiB blob to the SOURCE via a real REv2
//     ByteStream.Write client RPC (the path Bazel uses to upload to a
//     remote cache).
//  4. Construct the replicator with source and sink CAS access set
//     up through the source/sink's gRPC clients (i.e., the source and
//     sink as seen by bb_copy are remote, as they would be in
//     production bb_copy against two bb_storage instances).
//  5. Run Replicate().
//  6. Read the blob from the SINK via a real REv2 ByteStream.Read
//     client RPC (the path Bazel uses to download from a remote
//     cache after a cache hit).
//  7. Verify the bytes match the original, and that
//     FindMissingBlobs on the sink reports the blob as present.
//
// Before the fix, step 6 would have failed with `NotFound`: the
// replicator would have stored the source's chunk mapping into the
// sink's CMS verbatim (with IsValidated=true under the source's CDC
// parameters), and the sink's validating wrapper would have
// short-circuited it. The sink's CS would have contained re-chunked
// sub-chunks plus nested mappings for the (foreign) chunk digests,
// leaving the top-level mapping unresolvable.
func TestReplicatorFullRPCRoundTrip(t *testing.T) {
	ctx := context.Background()
	sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 64, HorizonSizeBytes: 32768}

	// --- Both source and sink are real gRPC servers (bufconn) --------
	sourceConn, _, _ := newCASRPCServer(t, sourceParams)
	sinkConn, sinkChunkBytesReader, sinkFetcher := newCASRPCServer(t, sinkParams)

	// --- Build bb_copy-style source/sink CAS through gRPC clients ---
	// Mirror what cmd/bb_copy/main.go does after NewCASFromConfiguration
	// returns a CAS with gRPC-backed ChunkStorage and ChunkMappingStorage.
	sourceCSClient := grpcclients.NewCSBlobAccess(sourceConn, false)
	sourceCMSClient := grpcclients.NewCMSBlobAccess(sourceConn)
	sinkCSClient := grpcclients.NewCSBlobAccess(sinkConn, false)
	sinkCMSClient := grpcclients.NewCMSBlobAccess(sinkConn)

	sourceReaderPutter := cas.NewReaderPutter(sourceCSClient, sourceCMSClient)
	sinkReaderPutter := cas.NewReaderPutter(sinkCSClient, sinkCMSClient)
	sourceFetcher := blobstore.NewBlobAccessMappingFetcher(sourceCMSClient)
	sourceChunkBytesReader := cas.NewChunkBytesReader(sourceCSClient)

	_ = sourceReaderPutter // drives the source's CS+CMS Put methods through RPC

	replicator := cas.NewReplicator(
		sinkReaderPutter,
		sourceChunkBytesReader,
		sourceCMSClient,
		sourceFetcher,
		staticCDCParams{params: sourceParams},
		sinkCSClient,
		sinkCMSClient,
		staticCDCParams{params: sinkParams},
		digest.EmptyInstanceName,
	)

	// --- Build the test blob -----------------------------------------
	data := make([]byte, 100000)
	rand.New(rand.NewSource(13)).Read(data)
	hashBytes := sha256.Sum256(data)
	hash := hex.EncodeToString(hashBytes[:])
	const instanceName = ""

	// --- Step 3: ByteStream.Write to source via real RPC ------------
	bsWriteClient := bytestream.NewByteStreamClient(sourceConn)
	resourceName := instanceName + "/uploads/1/blobs/" + hash + "/" + digestInt64ToStr(int64(len(data)))
	wstream, err := bsWriteClient.Write(ctx)
	require.NoError(t, err)
	require.NoError(t, wstream.Send(&bytestream.WriteRequest{
		ResourceName: resourceName,
		Data:         data,
		FinishWrite:  true,
	}))
	wresp, err := wstream.CloseAndRecv()
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), wresp.CommittedSize)

	// Compute the digest of the data we just uploaded.
	fn := digest.MustNewFunction(instanceName, remoteexecution.DigestFunction_SHA256)
	gen := fn.NewGenerator(int64(len(data)))
	_, err = gen.Write(data)
	require.NoError(t, err)
	blobDigest := gen.Sum()

	// --- Step 5: Run the replicator (as bb_copy does) ----------------
	require.NoError(t, replicator.Replicate(ctx, blobDigest.ToSingletonSet()),
		"Replicate from the source gRPC CAS to the sink gRPC CAS failed")

	// --- Step 6: ByteStream.Read from sink via real RPC --------------
	bsReadClient := bytestream.NewByteStreamClient(sinkConn)
	readName := instanceName + "/blobs/" + hash + "/" + digestInt64ToStr(int64(len(data)))
	rstream, err := bsReadClient.Read(ctx, &bytestream.ReadRequest{ResourceName: readName})
	require.NoError(t, err, "ByteStream.Read RPC against the sink failed")
	reassembled := make([]byte, 0, len(data))
	for {
		resp, err := rstream.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err, "ByteStream.Read Recv on the sink returned an error")
		reassembled = append(reassembled, resp.Data...)
	}
	require.Equal(t, data, reassembled,
		"Bytes read from the sink via ByteStream.Read RPC must match the original")

	// --- Step 7: FindMissingBlobs on the sink ----------------------
	casClient := remoteexecution.NewContentAddressableStorageClient(sinkConn)
	missing, err := casClient.FindMissingBlobs(ctx, &remoteexecution.FindMissingBlobsRequest{
		InstanceName: instanceName,
		BlobDigests:  []*remoteexecution.Digest{blobDigest.GetProto()},
	})
	require.NoError(t, err)
	require.Empty(t, missing.MissingBlobDigests,
		"FindMissingBlobs on the sink must report the replicated blob present")

	// --- Random-access read through cas.ReadBlobAt ------------------
	buf := make([]byte, 256)
	n, err := cas.ReadBlobAt(ctx, sinkChunkBytesReader, sinkFetcher, sinkParams, blobDigest, buf, 4096)
	require.NoError(t, err)
	require.Equal(t, 256, n)
	require.Equal(t, data[4096:4096+256], buf)

	// Check that the source blob is also readable, to make sure
	// the test setup didn't break the source side.
	sourceReader, err := cas.GetReader(ctx, sourceChunkBytesReader, sourceFetcher, sourceParams, blobDigest, 0)
	require.NoError(t, err)
	sourceBytes, err := io.ReadAll(sourceReader)
	require.NoError(t, err)
	require.True(t, bytes.Equal(data, sourceBytes), "Source blob bytes must match what we uploaded")
}

// staticCDCParams is a tiny CDCParametersFetcher that returns a fixed
// set of parameters. Shared by the RPC- and ZIP-backed replicator
// integration tests in this package.
type staticCDCParams struct {
	params *remoteexecution.RepMaxCdcParams
}

func (f staticCDCParams) FetchCDCParameters(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.RepMaxCdcParams, error) {
	return f.params, nil
}

// memoryChunkStorage is an in-memory implementation of
// blobstore.BlobAccess[*chunk.Chunk] used as a Chunk Storage (CS) by the
// replicator integration tests. It is safe for concurrent use, as the
// real ReaderPutter pipelines concurrent chunk writes.
type memoryChunkStorage struct {
	mu     sync.Mutex
	chunks map[digest.Digest]*chunk.Chunk
}

func newMemoryChunkStorage() *memoryChunkStorage {
	return &memoryChunkStorage{chunks: map[digest.Digest]*chunk.Chunk{}}
}

func (s *memoryChunkStorage) Get(ctx context.Context, d digest.Digest) (*chunk.Chunk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.chunks[d]
	if !ok {
		return nil, status.Error(codes.NotFound, "Chunk is not present in Chunk Storage")
	}
	return c, nil
}

func (s *memoryChunkStorage) Put(ctx context.Context, d digest.Digest, c *chunk.Chunk) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chunks[d] = c
	return nil
}

func (s *memoryChunkStorage) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	missing := digest.NewSetBuilder(digests.Length())
	for _, d := range digests.Items() {
		if _, ok := s.chunks[d]; !ok {
			missing.Add(d)
		}
	}
	return missing.Build(), nil
}

func (*memoryChunkStorage) Prefetch(ctx context.Context, digests digest.Set) error { return nil }

func (*memoryChunkStorage) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	return &remoteexecution.ServerCapabilities{
		CacheCapabilities: &remoteexecution.CacheCapabilities{
			RepMaxCdcParams: &remoteexecution.RepMaxCdcParams{},
		},
	}, nil
}

// memoryCMS is an in-memory implementation of
// blobstore.BlobAccess[chunk.Mapping] used as a Chunk Mapping Storage
// (CMS) by the replicator integration tests. It is safe for concurrent
// use.
type memoryCMS struct {
	mu       sync.Mutex
	mappings map[digest.Digest]chunk.Mapping
}

func newMemoryCMS() *memoryCMS {
	return &memoryCMS{mappings: map[digest.Digest]chunk.Mapping{}}
}

func (s *memoryCMS) Get(ctx context.Context, d digest.Digest) (chunk.Mapping, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.mappings[d]
	if !ok {
		return chunk.Mapping{}, status.Error(codes.NotFound, "Chunk mapping is not present in Chunk Mapping Storage")
	}
	return m, nil
}

func (s *memoryCMS) Put(ctx context.Context, d digest.Digest, m chunk.Mapping) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mappings[d] = m
	return nil
}

func (s *memoryCMS) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	missing := digest.NewSetBuilder(digests.Length())
	for _, d := range digests.Items() {
		if _, ok := s.mappings[d]; !ok {
			missing.Add(d)
		}
	}
	return missing.Build(), nil
}

func (*memoryCMS) Prefetch(ctx context.Context, digests digest.Set) error { return nil }

func (*memoryCMS) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	return &remoteexecution.ServerCapabilities{
		CacheCapabilities: &remoteexecution.CacheCapabilities{
			RepMaxCdcParams: &remoteexecution.RepMaxCdcParams{},
		},
	}, nil
}

// digestInt64ToStr converts an int64 blob size to its decimal string
// form, used in REv2 ByteStream resource names.
func digestInt64ToStr(n int64) string {
	if n == 0 {
		return "0"
	}
	negative := n < 0
	if negative {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if negative {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// newCASRPCServer creates a bufconn-backed gRPC server that mimics
// bb_storage's Content Addressable Storage server: in-memory Chunk
// Storage with the given CDC parameters, Chunk Mapping Storage
// wrapped in chunkmappingvalidating, and the REv2 ByteStream +
// ContentAddressableStorage services registered.
//
// It returns a gRPC client connection and the in-memory backend
// objects so tests can inspect state directly.
func newCASRPCServer(t *testing.T, params *remoteexecution.RepMaxCdcParams) (*grpc.ClientConn, reader.Reader[[]byte], chunk.MappingFetcher) {
	t.Helper()

	cs := newMemoryChunkStorage()
	cmsUnderlying := newMemoryCMS()
	chunkBytesReader := cas.NewChunkBytesReader(cs)
	cms := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(
		cmsUnderlying,
		cs,
		staticCDCParams{params: params},
		chunkBytesReader,
		cas.NewReaderPutter(cs, cmsUnderlying),
	)
	rp := cas.NewReaderPutter(cs, cms)
	allow := auth.NewStaticAuthorizer(func(digest.InstanceName) bool { return true })
	zstdPool := bb_zstd.NewUnboundedPool(
		[]zstd.EOption{zstd.WithEncoderConcurrency(1)},
		[]zstd.DOption{zstd.WithDecoderConcurrency(1)},
	)
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	bytestream.RegisterByteStreamServer(server,
		grpcservers.NewByteStreamServer(cs, cms, staticCDCParams{params: params}, zstdPool, rp))
	remoteexecution.RegisterContentAddressableStorageServer(server,
		grpcservers.NewContentAddressableStorageServer(
			cs, cms, staticCDCParams{params: params}, rp,
			allow, allow, int64(4<<20), 100000,
		))
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	conn, err := grpc.DialContext(context.Background(), "bufnet",
		grpc.WithDialer(func(string, time.Duration) (net.Conn, error) { return lis.Dial() }),
		grpc.WithInsecure())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn, chunkBytesReader, blobstore.NewBlobAccessMappingFetcher(cms)
}
