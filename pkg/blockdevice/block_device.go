package blockdevice

import (
	"io"
	"math"
	"os"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BlockDevice is an interface for interacting with a block device like
// storage medium. Block devices support random access reads and writes.
// They differ from plain files, in that their size is fixed.
//
// Storage media tend to store data in sectors. These sectors cannot be
// read from and written to partially. Though the ReadAt() and WriteAt()
// methods provided by this interface do not require I/O to be sector
// aligned, not doing so may impact performance, particularly when
// writing.
//
// For writes, it is suggested that data is padded with zero bytes to
// form full sectors. This prevents the kernel from performing reads
// that are needed to compute the new sector contents.
//
// Because of caching, writes may not be applied against the underlying
// storage medium immediately. This can be problematic in case the order
// of writes matters. The Sync() function can be used to block execution
// until all previous writes are persisted.
type BlockDevice interface {
	io.ReaderAt
	io.WriterAt

	Sync() error
	Close() error
}

var _ BlockDevice = (*os.File)(nil)

// intFromInt64Size converts a size in bytes, provided as an int64, into a
// native int. It returns an error if the size is negative or exceeds the
// largest positive value that can be represented as an int on the
// current platform.
//
// On 64-bit platforms this never rejects realistic sizes. On 32-bit
// platforms (e.g., linux/386, linux/arm) int is 32 bits wide, meaning
// sizes of 2 GiB or more cannot be represented as a positive int. A
// plain int(sizeBytes) conversion would silently truncate such sizes,
// causing the memory mapping to cover only a fraction of the underlying
// device/file, while the full geometry is reported to callers. Validating
// the size here makes the conversion provably lossless.
func intFromInt64Size(sizeBytes int64) (int, error) {
	if sizeBytes < 0 || sizeBytes > int64(math.MaxInt) {
		return 0, status.Errorf(codes.FailedPrecondition, "Size of %d bytes cannot be memory mapped on this platform, as it cannot be represented as a native integer", sizeBytes)
	}
	return int(sizeBytes), nil
}
