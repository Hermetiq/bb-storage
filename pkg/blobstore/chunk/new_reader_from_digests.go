package chunk

import (
	"context"
	"io"
	"sync"

	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sync/errgroup"
)

// Limits of pipelined chunk fetches during blob reassembly. They are
// fixed in code rather than configured, mirroring the write path
// (pkg/cas/reader_putter.go), as starting points to be measured in
// production.
const (
	// DefaultMaximumBytesInFlight is the size of the memory pool
	// that chunks in flight share, across every reader reassembling
	// a blob through NewReaderFromDigests(). Chunk sizes are bounded
	// by the CDC parameters, and Buildbarn accepts minimum chunk
	// sizes of up to 16 MiB, where chunks approach 32 MiB. Bounding
	// the pool in bytes rather than chunks keeps memory use bounded
	// at any chunk size.
	DefaultMaximumBytesInFlight = 32 << 20
	// MaximumChunksInFlightPerReader is how many chunks one reader
	// holds in flight at a time, while the pool has room.
	MaximumChunksInFlightPerReader = 8
)

// bytePool is a pool of memory that chunks in flight reserve their size
// from. Reserving never waits: when the pool lacks room, the chunk is
// fetched on its own, as it would be without pipelining, instead of
// blocking the consumer.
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

// defaultBytePool is shared by every reader created by
// NewReaderFromDigests(), bounding the total in-flight bytes across all
// blob reassemblies in the process.
var defaultBytePool = &bytePool{available: DefaultMaximumBytesInFlight}

// digestsReader is an io.Reader that stitches together the contents of
// a blob based on an ordered slice of chunk digests.
type digestsReader struct {
	ctx              context.Context
	chunkBytesReader reader.Reader[[]byte]
	chunkDigests     []digest.Digest
	pool             *bytePool

	// Index of the next chunk to be fetched.
	nextChunkIndex int
	// Chunks fetched ahead of the consumer. Only the first entry may
	// have been consumed partially.
	buffered       [][]byte
	bufferedOffset int
}

// NewReaderFromDigests creates an io.Reader that yields the
// concatenated contents of the chunks identified by the provided
// digests.
//
// Chunks are fetched concurrently, with the bytes in flight bounded by
// a process-wide pool of DefaultMaximumBytesInFlight that is shared by
// every reader created by this function. This bounds memory use and
// concurrent Chunk Storage fetches at any chunk size, mirroring the
// write path.
func NewReaderFromDigests(ctx context.Context, chunkDigests []digest.Digest, chunkBytesReader reader.Reader[[]byte]) io.Reader {
	return &digestsReader{
		ctx:              ctx,
		chunkBytesReader: chunkBytesReader,
		chunkDigests:     chunkDigests,
		pool:             defaultBytePool,
	}
}

// NewReaderFromDigestsWithMaximumBytesInFlight is identical to
// NewReaderFromDigests(), except that chunks in flight reserve memory
// from a pool of the given size that this reader doesn't share. It is
// intended for tests that need to exercise the byte-bound behavior with
// proportionally smaller parameters.
func NewReaderFromDigestsWithMaximumBytesInFlight(ctx context.Context, chunkDigests []digest.Digest, chunkBytesReader reader.Reader[[]byte], maximumBytesInFlight int64) io.Reader {
	return &digestsReader{
		ctx:              ctx,
		chunkBytesReader: chunkBytesReader,
		chunkDigests:     chunkDigests,
		pool:             &bytePool{available: maximumBytesInFlight},
	}
}

// prefetch fetches all chunks that are needed to fill a buffer of the
// given size, so that the subsequent copy never has to block on a
// single chunk fetch. Chunks are fetched concurrently, but the number
// of chunks in flight and the bytes they hold are bounded by a shared
// pool, mirroring the write path.
func (r *digestsReader) prefetch(size int) error {
	// Determine how many chunks are required to fill the buffer.
	available := int64(0)
	for i, data := range r.buffered {
		if i == 0 {
			available += int64(len(data) - r.bufferedOffset)
		} else {
			available += int64(len(data))
		}
	}
	end := r.nextChunkIndex
	for available < int64(size) && end < len(r.chunkDigests) {
		available += r.chunkDigests[end].GetSizeBytes()
		end++
	}
	if end == r.nextChunkIndex {
		return nil
	}

	chunkData := make([][]byte, end-r.nextChunkIndex)
	base := r.nextChunkIndex

	// Chunks are fetched concurrently, with up to
	// MaximumChunksInFlightPerReader chunks in flight, each holding a
	// reservation of its size from the shared pool. A chunk whose
	// size doesn't fit in the pool, or when the pool is full, is
	// fetched on its own, as without pipelining, instead of waiting
	// for room. This bounds both goroutine count and in-flight bytes
	// at any chunk size, mirroring pkg/cas/reader_putter.go.
	slots := make(chan struct{}, MaximumChunksInFlightPerReader)
	release := func(sizeBytes int64, reserved bool) {
		if reserved {
			r.pool.release(sizeBytes)
		}
		<-slots
	}

	group, groupCtx := errgroup.WithContext(r.ctx)
	for i := base; i < end; i++ {
		sizeBytes := r.chunkDigests[i].GetSizeBytes()
		idx := i

		// Take one of this reader's slots, waiting for its own
		// earlier chunks if all are taken. Chunks waiting in the
		// batch hold slots too, so dispatch the batch first when all
		// slots are taken.
		select {
		case slots <- struct{}{}:
		default:
			if err := group.Wait(); err != nil {
				return err
			}
			select {
			case slots <- struct{}{}:
			case <-r.ctx.Done():
				return util.StatusFromContext(r.ctx)
			}
		}

		if r.pool.tryReserve(sizeBytes) {
			// Fetch concurrently with the batch. The reservation
			// and the slot are released once the fetch completes.
			group.Go(func() error {
				defer release(sizeBytes, true)
				data, err := r.chunkBytesReader.Read(groupCtx, r.chunkDigests[idx])
				if err != nil {
					return util.StatusWrapf(err, "Failed to fetch chunk at index %d", idx)
				}
				chunkData[idx-base] = data
				return nil
			})
		} else {
			// The pool is full, or the chunk is larger than the
			// whole pool. Fetch this chunk on its own, as without
			// pipelining, instead of waiting for room. Release this
			// chunk's slot so the next iteration doesn't have to
			// wait for it.
			<-slots
			if err := group.Wait(); err != nil {
				return err
			}
			data, err := r.chunkBytesReader.Read(r.ctx, r.chunkDigests[idx])
			if err != nil {
				return util.StatusWrapf(err, "Failed to fetch chunk at index %d", idx)
			}
			chunkData[idx-base] = data
		}
	}
	if err := group.Wait(); err != nil {
		// Discard the batch, so that a retry starts from a clean slate.
		return err
	}
	r.buffered = append(r.buffered, chunkData...)
	r.nextChunkIndex = end
	return nil
}

func (r *digestsReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := r.prefetch(len(p)); err != nil {
		return 0, err
	}

	// Copy as much data as available from the buffered chunks into p.
	// As prefetch fetches all chunks required this will only be short
	// if the end of the blob is reached.
	n := 0
	for n < len(p) && len(r.buffered) > 0 {
		c := copy(p[n:], r.buffered[0][r.bufferedOffset:])
		n += c
		r.bufferedOffset += c
		if r.bufferedOffset >= len(r.buffered[0]) {
			r.buffered[0] = nil
			r.buffered = r.buffered[1:]
			r.bufferedOffset = 0
		}
	}

	if len(r.buffered) == 0 && r.nextChunkIndex >= len(r.chunkDigests) {
		return n, io.EOF
	}
	return n, nil
}
