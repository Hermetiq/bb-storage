//go:build darwin || freebsd || linux
// +build darwin freebsd linux

package blockdevice

import (
	"io"
	"syscall"

	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sys/unix"
)

// fileDescriptorBlockDevice is a BlockDevice that is backed by a file
// descriptor referring either to a regular file or UNIX device node.
type fileDescriptorBlockDevice struct {
	fd        int
	sizeBytes int64
}

func (bd *fileDescriptorBlockDevice) ReadAt(p []byte, off int64) (int, error) {
	// Don't read through a memory map, even though that would save
	// a system call. Linux can't reclaim pages that were recently
	// read through a memory map right away. When storage runs in a
	// container, the page cache fills up the container's memory
	// limit, so that every write needs to reclaim pages. If too few
	// of them can be reclaimed, Linux takes the container to be
	// short on memory, and shrinks the receive windows of its TCP
	// connections for a second at a time. Clients that write to
	// storage then stall.
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if off > bd.sizeBytes {
		return 0, io.EOF
	}
	atEnd := false
	if remaining := bd.sizeBytes - off; int64(len(p)) > remaining {
		p = p[:remaining]
		atEnd = true
	}

	// The pread() system call may return less data than requested.
	nTotal := 0
	for len(p) > 0 {
		n, err := unix.Pread(bd.fd, p, off)
		if err != nil {
			return nTotal, err
		}
		if n == 0 {
			// The file was truncated after it was opened.
			return nTotal, io.EOF
		}
		nTotal += n
		p = p[n:]
		off += int64(n)
	}
	if atEnd {
		return nTotal, io.EOF
	}
	return nTotal, nil
}

func (bd *fileDescriptorBlockDevice) WriteAt(p []byte, off int64) (int, error) {
	// The pwrite() system call cannot return a size and error at
	// the same time. If an error occurs after one or more bytes are
	// written, it returns the size without an error (a "short
	// write"). As WriteAt() must return an error in those cases, we
	// must invoke pwrite() repeatedly.
	nTotal := 0
	for len(p) > 0 {
		n, err := unix.Pwrite(bd.fd, p, off)
		if err != nil {
			return nTotal, err
		}
		nTotal += n
		p = p[n:]
		off += int64(n)
	}
	return nTotal, nil
}

func (bd *fileDescriptorBlockDevice) Sync() error {
	return unix.Fsync(bd.fd)
}

func (bd *fileDescriptorBlockDevice) Close() error {
	if err := unix.Close(bd.fd); err != nil {
		return util.StatusWrap(err, "Failed to close file descriptor")
	}
	return nil
}
