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

// A mapping's byte length must be positive and fit in a Go slice on this
// architecture. A size of zero is rejected, as mmap(2) rejects zero-length
// mappings with EINVAL on Linux, FreeBSD and macOS.
func intFromInt64Size(sizeBytes int64) (int, error) {
	if sizeBytes <= 0 || sizeBytes > int64(math.MaxInt) {
		return 0, status.Errorf(codes.FailedPrecondition, "Size of %d bytes cannot be memory mapped on this platform", sizeBytes)
	}
	return int(sizeBytes), nil
}

// Round the file size up to whole sectors without overflowing the mapping length.
func roundedFileSize(minimumSizeBytes, sectorSizeBytes int) (int, error) {
	if minimumSizeBytes <= 0 {
		return 0, status.Errorf(codes.FailedPrecondition, "Block device size of %d bytes is not positive", minimumSizeBytes)
	}
	remainder := minimumSizeBytes % sectorSizeBytes
	if remainder == 0 {
		return minimumSizeBytes, nil
	}
	padding := sectorSizeBytes - remainder
	if minimumSizeBytes > math.MaxInt-padding {
		return 0, status.Errorf(codes.FailedPrecondition, "Size of %d bytes rounded to %d-byte sectors cannot be memory mapped on this platform", minimumSizeBytes, sectorSizeBytes)
	}
	return minimumSizeBytes + padding, nil
}
