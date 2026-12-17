//go:build freebsd
// +build freebsd

package blockdevice

import (
	"io"
	"runtime/debug"
	"syscall"

	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// memoryMappedBlockDevice is a BlockDevice that reads through a memory
// map, and writes through the file descriptor. Writing through a memory
// map would trigger page faults that cause data to be read.
type memoryMappedBlockDevice struct {
	fileDescriptorBlockDevice
	data []byte
}

// newMemoryMappedBlockDevice creates a BlockDevice from a file
// descriptor referring to a UNIX device node. FreeBSD's device nodes
// can only be read from at sector boundaries. A memory map doesn't have
// that restriction.
func newMemoryMappedBlockDevice(fd, sizeBytes int) (BlockDevice, error) {
	data, err := unix.Mmap(fd, 0, sizeBytes, syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to memory map block device")
	}
	return &memoryMappedBlockDevice{
		fileDescriptorBlockDevice: fileDescriptorBlockDevice{
			fd:        fd,
			sizeBytes: int64(sizeBytes),
		},
		data: data,
	}, nil
}

func (bd *memoryMappedBlockDevice) ReadAt(p []byte, off int64) (n int, err error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if off > int64(len(bd.data)) {
		return 0, io.EOF
	}

	// Install a page fault handler, so that I/O errors against the
	// memory map (e.g., due to disk failure) don't cause us to
	// crash.
	old := debug.SetPanicOnFault(true)
	defer func() {
		debug.SetPanicOnFault(old)
		if recover() != nil {
			err = status.Error(codes.Internal, "Page fault occurred while reading from memory map")
		}
	}()

	n = copy(p, bd.data[off:])
	if n < len(p) {
		err = io.EOF
	}
	return n, err
}

func (bd *memoryMappedBlockDevice) Close() error {
	var errors []error

	if err := unix.Munmap(bd.data); err != nil {
		errors = append(errors, util.StatusWrap(err, "Failed to unmap memory region"))
	}

	if err := bd.fileDescriptorBlockDevice.Close(); err != nil {
		errors = append(errors, err)
	}

	if len(errors) == 0 {
		return nil
	}
	return util.StatusFromMultiple(errors)
}
