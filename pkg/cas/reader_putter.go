package cas

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"sync"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"
	cdc "github.com/buildbarn/go-cdc"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ReaderPutter abstracts putting streams of data into the Content
// Addressable Storage (CAS).
type ReaderPutter interface {
	// PutReader puts the contents of the reader into the CAS.
	PutReader(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error
	// PutReaderAt puts the contents of the reader into the CAS,
	// utilizing the random access afforded by the io.ReaderAt
	// interface.
	PutReaderAt(ctx context.Context, d digest.Digest, r io.ReaderAt, params *remoteexecution.RepMaxCdcParams) error
}

// Limits of pipelined chunk uploads. They are fixed in code rather than
// configured, as starting points to be measured in production.
const (
	// DefaultMaximumBytesInFlight is the size of the memory pool that
	// chunks in flight share, across every upload in the process
	// whose ReaderPutter was created with NewReaderPutter(). Chunk
	// sizes are bounded by the CDC parameters, and Buildbarn accepts
	// minimum chunk sizes of up to 16 MiB, where chunks approach
	// 32 MiB. Bounding the pool in bytes rather than chunks keeps
	// memory use bounded at any chunk size.
	DefaultMaximumBytesInFlight = 32 << 20
	// MaximumChunksInFlightPerUpload is how many chunks one upload
	// holds in flight, and looks up in one FindMissing() call, while
	// the pool has room.
	MaximumChunksInFlightPerUpload = 8
)

// bytePool is a pool of memory that chunks in flight reserve their size
// from. Reserving never waits: when the pool lacks room, the chunk is
// written on its own, as it would be without pipelining.
type bytePool struct {
	lock      sync.Mutex
	available int64
}

func (p *bytePool) tryReserve(sizeBytes int64) bool {
	p.lock.Lock()
	defer p.lock.Unlock()
	if sizeBytes > p.available {
		return false
	}
	p.available -= sizeBytes
	return true
}

func (p *bytePool) release(sizeBytes int64) {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.available += sizeBytes
}

var defaultBytePool = &bytePool{available: DefaultMaximumBytesInFlight}

type readerPutter struct {
	chunkStorage        blobstore.BlobAccess[*chunk.Chunk]
	chunkMappingStorage blobstore.BlobAccess[chunk.Mapping]
	pool                *bytePool
}

// NewReaderPutter creates a ReaderPutter that writes to the CAS.
//
// Uploads of blobs that span multiple chunks are pipelined: chunks are
// looked up in batches while the stream is still being chunked, and
// missing chunks are written concurrently. The memory taken by chunks
// in flight is bounded by DefaultMaximumBytesInFlight, shared by every
// ReaderPutter created by this function.
func NewReaderPutter(chunkStorage blobstore.BlobAccess[*chunk.Chunk], chunkMappingStorage blobstore.BlobAccess[chunk.Mapping]) ReaderPutter {
	return &readerPutter{
		chunkStorage:        chunkStorage,
		chunkMappingStorage: chunkMappingStorage,
		pool:                defaultBytePool,
	}
}

// NewReaderPutterWithMaximumBytesInFlight is identical to
// NewReaderPutter(), except that chunks in flight reserve memory from a
// pool of the given size that this ReaderPutter doesn't share.
func NewReaderPutterWithMaximumBytesInFlight(chunkStorage blobstore.BlobAccess[*chunk.Chunk], chunkMappingStorage blobstore.BlobAccess[chunk.Mapping], maximumBytesInFlight int64) ReaderPutter {
	return &readerPutter{
		chunkStorage:        chunkStorage,
		chunkMappingStorage: chunkMappingStorage,
		pool:                &bytePool{available: maximumBytesInFlight},
	}
}

// pendingChunk is a chunk that has been read from the stream, but not
// yet looked up or written.
type pendingChunk struct {
	digest digest.Digest
	chunk  *chunk.Chunk
	// Whether the chunk holds a reservation from the pool and a slot
	// of its upload, which must be given back once it is written.
	reserved bool
}

// writeChunks looks up a batch of chunks in one FindMissing() call, and
// writes the missing ones concurrently. release is called for every
// chunk once it no longer needs to be held in memory.
func (rp *readerPutter) writeChunks(ctx context.Context, chunks []pendingChunk, release func(pendingChunk)) error {
	digests := digest.NewSetBuilder(len(chunks))
	for _, c := range chunks {
		digests.Add(c.digest)
	}
	missing, err := rp.chunkStorage.FindMissing(ctx, digests.Build())
	if err != nil {
		for _, c := range chunks {
			release(c)
		}
		return err
	}
	missingDigests := make(map[digest.Digest]struct{}, missing.Length())
	for _, d := range missing.Items() {
		missingDigests[d] = struct{}{}
	}

	group, groupCtx := errgroup.WithContext(ctx)
	for _, c := range chunks {
		if _, ok := missingDigests[c.digest]; !ok {
			// Present already, or written for an earlier
			// occurrence in this batch.
			release(c)
			continue
		}
		delete(missingDigests, c.digest)
		group.Go(func() error {
			defer release(c)
			if err := rp.chunkStorage.Put(groupCtx, c.digest, c.chunk); err != nil {
				return util.StatusWrap(err, "Failed to save chunk")
			}
			return nil
		})
	}
	return group.Wait()
}

func (rp *readerPutter) PutReader(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
	digestFunction := d.GetDigestFunction()

	if IsSingleChunk(params, d) {
		// Blob will fit in a single chunk, so we read it directly
		// making sure the stream does not add up to more bytes than
		// advertised.
		data, err := io.ReadAll(io.LimitReader(r, d.GetSizeBytes()+1))
		if err != nil {
			return util.StatusWrap(err, "Failed to read write stream")
		}
		if int64(len(data)) > d.GetSizeBytes() {
			return status.Errorf(codes.InvalidArgument, "Blob digest mismatch, digest is supposed to be %d bytes but have already received %d bytes", d.GetSizeBytes(), len(data))
		}
		c := chunk.NewChunk(data)
		if actual := c.ComputeDigest(digestFunction); actual != d {
			return status.Errorf(codes.InvalidArgument, "Blob digest mismatch, advertised %s, actual %s", d, actual)
		}
		if d.GetSizeBytes() > 0 {
			missing, err := rp.chunkStorage.FindMissing(ctx, d.ToSingletonSet())
			if err != nil {
				return err
			}
			if !missing.Empty() {
				if err := rp.chunkStorage.Put(ctx, d, c); err != nil {
					return util.StatusWrap(err, "Failed to save chunk")
				}
			}
		}
		return nil
	}

	cdcChunker := cdc.NewRepMaxContentDefinedChunker(
		&cdc.FastContentDefinedChunkerGearTable,
		int(params.MinChunkSizeBytes),
		int(params.HorizonSizeBytes),
	)
	chunkReader := cdcChunker.NewChunkReader(
		bufio.NewReaderSize(r, cdcChunker.GetMaximumPeekSizeBytes()),
	)
	wholeGen := digestFunction.NewGenerator(d.GetSizeBytes())

	// Chunks are looked up and written in batches, in the background,
	// while the stream is chunked further. Each chunk in flight holds
	// a reservation of its size from the shared pool, and one of this
	// upload's slots.
	ctxWithCancel, cancel := context.WithCancel(ctx)
	defer cancel()
	group, groupCtx := errgroup.WithContext(ctxWithCancel)
	slots := make(chan struct{}, MaximumChunksInFlightPerUpload)
	release := func(c pendingChunk) {
		if c.reserved {
			rp.pool.release(int64(len(c.chunk.GetBytes())))
			<-slots
		}
	}
	var batch []pendingChunk
	dispatch := func() {
		if len(batch) > 0 {
			chunks := batch
			batch = nil
			group.Go(func() error {
				return rp.writeChunks(groupCtx, chunks, release)
			})
		}
	}
	// fail ends the upload, waiting for the writes in flight to
	// stop. If a write in the background had already failed, that is
	// what is reported, as it likely caused the upload to end. Writes
	// that fail from here on only do so because they are cancelled.
	fail := func(err error) error {
		if groupCtx.Err() != nil && ctx.Err() == nil {
			err = context.Cause(groupCtx)
		}
		for _, c := range batch {
			release(c)
		}
		batch = nil
		cancel()
		group.Wait()
		return err
	}

	chunkDigests := make([]digest.Digest, 0)
	var offset uint64
	for {
		// Stop reading as soon as a write in the background has
		// failed, or the caller went away.
		if groupCtx.Err() != nil {
			return fail(util.StatusFromContext(groupCtx))
		}

		chunkData, err := chunkReader.ReadNextChunk()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fail(util.StatusWrap(err, "Failed to chunk write stream"))
		}

		// Stop before writing anything for a stream that is longer
		// than its digest says.
		offset += uint64(len(chunkData))
		if offset > uint64(d.GetSizeBytes()) {
			return fail(status.Errorf(codes.InvalidArgument, "Blob digest mismatch, digest is supposed to be %d bytes but have already received %d bytes", d.GetSizeBytes(), offset))
		}

		// The chunker returns data that aliases an internal buffer
		// which gets reused between calls. Copy it, so that the
		// resulting chunk may be retained for as long as desired.
		c := chunk.NewChunk(bytes.Clone(chunkData))
		chunkDigest := c.ComputeDigest(digestFunction)
		if _, err := wholeGen.Write(c.GetBytes()); err != nil {
			return fail(status.Error(codes.Internal, "Could not compute digest of blob"))
		}
		chunkDigests = append(chunkDigests, chunkDigest)

		// Take one of this upload's slots, waiting for its own
		// earlier chunks if all are taken. Chunks waiting in the
		// batch hold slots too, so send the batch on its way first.
		select {
		case slots <- struct{}{}:
		default:
			dispatch()
			select {
			case slots <- struct{}{}:
			case <-groupCtx.Done():
				return fail(util.StatusFromContext(groupCtx))
			}
		}

		if rp.pool.tryReserve(int64(len(c.GetBytes()))) {
			batch = append(batch, pendingChunk{digest: chunkDigest, chunk: c, reserved: true})
			if len(batch) == MaximumChunksInFlightPerUpload {
				dispatch()
			}
		} else {
			// The pool is full, or the chunk is larger than
			// the whole pool. Write this chunk on its own, as
			// without pipelining, instead of waiting for room.
			<-slots
			dispatch()
			if err := rp.writeChunks(groupCtx, []pendingChunk{{digest: chunkDigest, chunk: c}}, release); err != nil {
				return fail(err)
			}
		}
	}
	dispatch()
	if err := group.Wait(); err != nil {
		return err
	}

	// Verify the whole blob against the advertised digest.
	if actual := wholeGen.Sum(); actual != d {
		return status.Errorf(codes.InvalidArgument, "Blob digest mismatch, advertised %s, actual %s", d, actual)
	}

	// A single chunk is the trivial case: it already lives in the
	// chunk storage and needs no chunk mapping.
	if len(chunkDigests) <= 1 {
		return nil
	}

	chunkMapping, err := chunk.NewMappingFromDigests(chunkDigests, uint64(d.GetSizeBytes()), true)
	if err != nil {
		return err
	}
	if err := rp.chunkMappingStorage.Put(ctx, d, chunkMapping); err != nil {
		return util.StatusWrap(err, "Could not save chunk mapping for blob")
	}
	return nil
}

func (rp *readerPutter) PutReaderAt(ctx context.Context, d digest.Digest, r io.ReaderAt, params *remoteexecution.RepMaxCdcParams) error {
	// TODO: As readerAt allows random access we can calculate all
	// chunks ahead of time with the parallelism afforded by repmaxcdc.
	// We can then check FMB for all the chunks and only upload any
	// missing ones.
	return rp.PutReader(ctx, d, io.NewSectionReader(r, 0, d.GetSizeBytes()), params)
}
