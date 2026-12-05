//go:build windows
// +build windows

package blockdevice_test

import (
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"syscall"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blockdevice"
	"github.com/stretchr/testify/require"
)

// newPreSizedBlockDevice opens a block device backed by a pre-created
// regular file of exactly sizeBytes zero bytes, so that
// NewBlockDeviceFromFile does not need to make the file sparse
// (FSCTL_SET_ZERO_DATA). This lets WriteAt be exercised through the
// memory map on filesystems (including WINE) that don't support sparse
// files, mirroring the non-sparse write path used in production.
func newPreSizedBlockDevice(t *testing.T, sizeBytes int) blockdevice.BlockDevice {
	t.Helper()
	blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")
	require.NoError(t, os.WriteFile(blockDevicePath, make([]byte, sizeBytes), 0o666))
	bd, _, _, err := blockdevice.NewBlockDeviceFromFile(blockDevicePath, sizeBytes, false)
	require.NoError(t, err)
	return bd
}

// TestWindowsWriteAtOffsetGuards verifies that the WriteAt offset
// validation mirrors ReadAt: negative offsets return EINVAL, offsets
// beyond EOF return io.EOF, and writes that overflow the device write
// only the prefix that fits (matching copy()/ReadAt semantics).
func TestWindowsWriteAtOffsetGuards(t *testing.T) {
	bd := newPreSizedBlockDevice(t, 4096)
	defer bd.Close()

	// Negative offset => EINVAL, mirroring ReadAt.
	n, err := bd.WriteAt([]byte("x"), -1)
	require.Equal(t, 0, n)
	require.ErrorIs(t, err, syscall.EINVAL)

	// Offset strictly beyond EOF => io.EOF, mirroring ReadAt.
	n, err = bd.WriteAt([]byte("x"), 4097)
	require.Equal(t, 0, n)
	require.ErrorIs(t, err, io.EOF)

	// Write at exactly EOF writes nothing; returns (0, nil) like ReadAt.
	n, err = bd.WriteAt([]byte("x"), 4096)
	require.Equal(t, 0, n)
	require.NoError(t, err)

	// Partial write: off + len(p) > len(data) writes the prefix that
	// fits and returns (prefixLen, nil), matching copy()/ReadAt semantics.
	n, err = bd.WriteAt([]byte("abcdefgh"), 4092)
	require.Equal(t, 4, n)
	require.NoError(t, err)

	var tail [8]byte
	m, err := bd.ReadAt(tail[:], 4092)
	require.Equal(t, 4, m)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, []byte("abcd"), tail[:4])
}

// TestWindowsWriteAtHappyPathCoherence verifies that on a healthy
// backing file the mapped write is observable by a subsequent mapped
// read at the same offset (the mapped view stays coherent), and that a
// full write returns n == len(p) with no error.
func TestWindowsWriteAtHappyPathCoherence(t *testing.T) {
	bd := newPreSizedBlockDevice(t, 64)
	defer bd.Close()

	payload := []byte("The quick brown fox jumps over the lazy dog!!")
	n, err := bd.WriteAt(payload, 0)
	require.Equal(t, len(payload), n)
	require.NoError(t, err)

	var got [45]byte
	m, err := bd.ReadAt(got[:], 0)
	require.Equal(t, 45, m)
	require.NoError(t, err)
	require.Equal(t, payload, got[:])
}

// TestWindowsWriteAtRestoresPanicOnFault verifies that WriteAt, like
// ReadAt, restores the prior value of debug.SetPanicOnFault on return
// (goroutine-local containment), regardless of the caller's setting.
func TestWindowsWriteAtRestoresPanicOnFault(t *testing.T) {
	bd := newPreSizedBlockDevice(t, 32)
	defer bd.Close()

	// Caller has SetPanicOnFault(false): preserved as false after WriteAt.
	debug.SetPanicOnFault(false)
	bd.WriteAt([]byte("x"), 0)
	require.False(t, debug.SetPanicOnFault(false))

	// Caller has SetPanicOnFault(true): preserved as true after WriteAt.
	debug.SetPanicOnFault(true)
	bd.WriteAt([]byte("x"), 0)
	require.True(t, debug.SetPanicOnFault(false))
}
