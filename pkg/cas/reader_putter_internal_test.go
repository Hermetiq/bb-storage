package cas

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"sync"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeChunkStorage is an in-memory Chunk Storage that records how
// many bytes are being written at any time, and how lookups are
// batched.
type fakeChunkStorage struct {
	lock               sync.Mutex
	chunks             map[digest.Digest]*chunk.Chunk
	writingBytes       int64
	maximumWritingSize int64
	findMissingSizes   []int
	putErr             error
	// When set, Put() waits for it to be closed or for its context
	// to end.
	block chan struct{}
	// Called with the number of bytes written so far by each Put().
	onPut func(storedBytes int64)
}

func newFakeChunkStorage() *fakeChunkStorage {
	return &fakeChunkStorage{chunks: map[digest.Digest]*chunk.Chunk{}}
}

func (s *fakeChunkStorage) Get(ctx context.Context, d digest.Digest) (*chunk.Chunk, error) {
	panic("not used")
}

func (s *fakeChunkStorage) Put(ctx context.Context, d digest.Digest, c *chunk.Chunk) error {
	size := int64(len(c.GetBytes()))
	s.lock.Lock()
	s.writingBytes += size
	if s.writingBytes > s.maximumWritingSize {
		s.maximumWritingSize = s.writingBytes
	}
	block, putErr := s.block, s.putErr
	s.lock.Unlock()
	defer func() {
		s.lock.Lock()
		s.writingBytes -= size
		s.lock.Unlock()
	}()

	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return util.StatusFromContext(ctx)
		}
	}
	if putErr != nil {
		return putErr
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	s.chunks[d] = c
	if s.onPut != nil {
		var stored int64
		for _, c := range s.chunks {
			stored += int64(len(c.GetBytes()))
		}
		s.onPut(stored)
	}
	return nil
}

func (s *fakeChunkStorage) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.findMissingSizes = append(s.findMissingSizes, digests.Length())
	missing := digest.NewSetBuilder(digests.Length())
	for _, d := range digests.Items() {
		if _, ok := s.chunks[d]; !ok {
			missing.Add(d)
		}
	}
	return missing.Build(), nil
}

func (s *fakeChunkStorage) Prefetch(ctx context.Context, digests digest.Set) error { return nil }

func (s *fakeChunkStorage) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	panic("not used")
}

// fakeChunkMappingStorage checks that every chunk of a mapping has been
// written by the time the mapping is published.
type fakeChunkMappingStorage struct {
	chunkStorage *fakeChunkStorage
	lock         sync.Mutex
	mappings     map[digest.Digest]chunk.Mapping
}

func (s *fakeChunkMappingStorage) Get(ctx context.Context, d digest.Digest) (chunk.Mapping, error) {
	panic("not used")
}

func (s *fakeChunkMappingStorage) Put(ctx context.Context, d digest.Digest, m chunk.Mapping) error {
	s.chunkStorage.lock.Lock()
	for _, chunkDigest := range m.GetDigests(d.GetInstanceName()) {
		if _, ok := s.chunkStorage.chunks[chunkDigest]; !ok {
			s.chunkStorage.lock.Unlock()
			return status.Errorf(codes.FailedPrecondition, "Mapping published before chunk %s was written", chunkDigest)
		}
	}
	s.chunkStorage.lock.Unlock()
	s.lock.Lock()
	defer s.lock.Unlock()
	s.mappings[d] = m
	return nil
}

func (s *fakeChunkMappingStorage) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	panic("not used")
}

func (s *fakeChunkMappingStorage) Prefetch(ctx context.Context, digests digest.Set) error { return nil }

func (s *fakeChunkMappingStorage) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	panic("not used")
}

// The largest CDC settings Buildbarn accepts use a minimum chunk size
// of 16 MiB. Tests use proportionally smaller chunks and pool, so that
// they run quickly, with the same ratio of chunk size to pool size.
const (
	testMinChunkSizeBytes = 16 << 10
	testMaxChunkSizeBytes = 2*testMinChunkSizeBytes - 1
	testPoolSizeBytes     = 2 * testMinChunkSizeBytes
)

var testCDCParams = &remoteexecution.RepMaxCdcParams{
	MinChunkSizeBytes: testMinChunkSizeBytes,
	HorizonSizeBytes:  8 * testMinChunkSizeBytes,
}

func newTestBlob(t *testing.T, sizeBytes int, seed int64) ([]byte, digest.Digest) {
	data := make([]byte, sizeBytes)
	rand.New(rand.NewSource(seed)).Read(data)
	generator := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256).NewGenerator(int64(sizeBytes))
	_, err := generator.Write(data)
	require.NoError(t, err)
	return data, generator.Sum()
}

func newTestReaderPutter(poolSizeBytes int64) (*readerPutter, *fakeChunkStorage, *fakeChunkMappingStorage) {
	chunkStorage := newFakeChunkStorage()
	chunkMappingStorage := &fakeChunkMappingStorage{chunkStorage: chunkStorage, mappings: map[digest.Digest]chunk.Mapping{}}
	rp := NewReaderPutterWithMaximumBytesInFlight(chunkStorage, chunkMappingStorage, poolSizeBytes).(*readerPutter)
	return rp, chunkStorage, chunkMappingStorage
}

func requirePoolFull(t *testing.T, rp *readerPutter, poolSizeBytes int64) {
	rp.pool.lock.Lock()
	defer rp.pool.lock.Unlock()
	require.Equal(t, poolSizeBytes, rp.pool.available, "Every reservation must be released")
}

func TestReaderPutterByteBound(t *testing.T) {
	// Many concurrent uploads share one pool. Writes in flight never
	// exceed the pool, plus at most one chunk per upload that goes on
	// its own because the pool was full.
	const uploads = 16
	rp, chunkStorage, chunkMappingStorage := newTestReaderPutter(testPoolSizeBytes)
	chunkStorage.block = make(chan struct{})
	ctx := context.Background()

	group, _ := errgroup.WithContext(ctx)
	digests := make([]digest.Digest, uploads)
	for i := 0; i < uploads; i++ {
		data, d := newTestBlob(t, 1<<20, int64(i))
		digests[i] = d
		group.Go(func() error {
			return rp.PutReader(ctx, d, bytes.NewReader(data), testCDCParams)
		})
	}
	close(chunkStorage.block)
	require.NoError(t, group.Wait())

	require.LessOrEqual(t, chunkStorage.maximumWritingSize, int64(testPoolSizeBytes+uploads*testMaxChunkSizeBytes))
	for _, d := range digests {
		_, ok := chunkMappingStorage.mappings[d]
		require.True(t, ok)
	}
	requirePoolFull(t, rp, testPoolSizeBytes)
}

func TestReaderPutterBatchesLookups(t *testing.T) {
	// With room in the pool, an upload looks up up to
	// MaximumChunksInFlightPerUpload chunks per call.
	rp, chunkStorage, _ := newTestReaderPutter(1 << 30)
	data, d := newTestBlob(t, 1<<20, 1)
	require.NoError(t, rp.PutReader(context.Background(), d, bytes.NewReader(data), testCDCParams))

	largest := 0
	for _, n := range chunkStorage.findMissingSizes {
		require.LessOrEqual(t, n, MaximumChunksInFlightPerUpload)
		if n > largest {
			largest = n
		}
	}
	require.Equal(t, MaximumChunksInFlightPerUpload, largest)
	require.Less(t, len(chunkStorage.findMissingSizes), 1<<20/testMinChunkSizeBytes/2)
	requirePoolFull(t, rp, 1<<30)
}

func TestReaderPutterOneChunkAtATimeWhenPoolIsFull(t *testing.T) {
	// A chunk that doesn't fit in the pool, here because the pool is
	// smaller than any chunk, is looked up and written on its own,
	// without waiting for the pool.
	rp, chunkStorage, chunkMappingStorage := newTestReaderPutter(testMinChunkSizeBytes - 1)
	data, d := newTestBlob(t, 512<<10, 2)
	require.NoError(t, rp.PutReader(context.Background(), d, bytes.NewReader(data), testCDCParams))

	for _, n := range chunkStorage.findMissingSizes {
		require.Equal(t, 1, n)
	}
	require.LessOrEqual(t, chunkStorage.maximumWritingSize, int64(testMaxChunkSizeBytes))
	_, ok := chunkMappingStorage.mappings[d]
	require.True(t, ok)
	requirePoolFull(t, rp, testMinChunkSizeBytes-1)
}

func TestReaderPutterCancellationReleasesReservations(t *testing.T) {
	rp, chunkStorage, chunkMappingStorage := newTestReaderPutter(testPoolSizeBytes)
	chunkStorage.block = make(chan struct{})
	data, d := newTestBlob(t, 1<<20, 3)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() {
		done <- rp.PutReader(ctx, d, bytes.NewReader(data), testCDCParams)
	}()
	require.Eventually(t, func() bool {
		chunkStorage.lock.Lock()
		defer chunkStorage.lock.Unlock()
		return chunkStorage.writingBytes > 0
	}, 5e9, 1e6)
	cancel()
	err := <-done
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Empty(t, chunkMappingStorage.mappings)
	requirePoolFull(t, rp, testPoolSizeBytes)
}

func TestReaderPutterFirstFailedWriteFailsUpload(t *testing.T) {
	rp, chunkStorage, chunkMappingStorage := newTestReaderPutter(testPoolSizeBytes)
	chunkStorage.putErr = status.Error(codes.Internal, "Disk on fire")
	data, d := newTestBlob(t, 1<<20, 4)

	err := rp.PutReader(context.Background(), d, bytes.NewReader(data), testCDCParams)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "Failed to save chunk: Disk on fire")
	require.Empty(t, chunkMappingStorage.mappings)
	requirePoolFull(t, rp, testPoolSizeBytes)
}

func TestReaderPutterOversizedStreamStopsEarly(t *testing.T) {
	// A stream longer than its digest says stops before writing
	// chunks beyond the advertised size.
	rp, chunkStorage, chunkMappingStorage := newTestReaderPutter(1 << 30)
	data, _ := newTestBlob(t, 1<<20, 5)
	_, d := newTestBlob(t, 256<<10, 5)
	var storedBytes int64
	chunkStorage.onPut = func(stored int64) { storedBytes = stored }

	err := rp.PutReader(context.Background(), d, io.MultiReader(bytes.NewReader(data)), testCDCParams)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.LessOrEqual(t, storedBytes, d.GetSizeBytes())
	require.Empty(t, chunkMappingStorage.mappings)
	requirePoolFull(t, rp, 1<<30)
}
