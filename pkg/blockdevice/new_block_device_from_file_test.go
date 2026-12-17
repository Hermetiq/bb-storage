package blockdevice_test

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blockdevice"
	"github.com/stretchr/testify/require"
)

func appendToFile(path, data string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(data)
	return errors.Join(err, f.Close())
}

func TestNewBlockDeviceFromFile(t *testing.T) {
	blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")
	blockDevice, sectorSizeBytes, sectorCount, err := blockdevice.NewBlockDeviceFromFile(blockDevicePath, 123456, true)
	require.NoError(t, err)

	// The sector size should be a power of two, and the number of
	// sectors should be sufficient to hold the required space.
	require.LessOrEqual(t, 512, sectorSizeBytes)
	require.Equal(t, 0, sectorSizeBytes&(sectorSizeBytes-1))
	require.Equal(t, int64((123456+sectorSizeBytes-1)/sectorSizeBytes), sectorCount)

	// The file on disk should have a size that corresponds to the
	// sector size and count.
	fileInfo, err := os.Stat(blockDevicePath)
	require.NoError(t, err)
	require.Equal(t, int64(sectorSizeBytes)*sectorCount, fileInfo.Size())

	// Test read, write and sync operations.
	n, err := blockDevice.WriteAt([]byte("Hello"), 12345)
	require.Equal(t, 5, n)
	require.NoError(t, err)

	var b [16]byte
	n, err = blockDevice.ReadAt(b[:], 12340)
	require.Equal(t, 16, n)
	require.NoError(t, err)
	require.Equal(t, []byte("\x00\x00\x00\x00\x00Hello\x00\x00\x00\x00\x00\x00"), b[:])

	require.NoError(t, blockDevice.Sync())

	// Reads should be limited to the size of the block device.
	sizeBytes := int64(sectorSizeBytes) * sectorCount
	n, err = blockDevice.ReadAt(b[:], sizeBytes-4)
	require.Equal(t, 4, n)
	require.Equal(t, io.EOF, err)
	n, err = blockDevice.ReadAt(b[:], sizeBytes-16)
	require.Equal(t, 16, n)
	require.NoError(t, err)
	n, err = blockDevice.ReadAt(b[:], sizeBytes+1)
	require.Equal(t, 0, n)
	require.Equal(t, io.EOF, err)
	n, err = blockDevice.ReadAt(b[:], -1)
	require.Equal(t, 0, n)
	require.Equal(t, syscall.EINVAL, err)

	if runtime.GOOS == "windows" {
		// Files that are memory mapped can't be truncated.
		require.Error(t, os.Truncate(blockDevicePath, 0))
	} else {
		// This should even be the case if the file is larger.
		require.NoError(t, appendToFile(blockDevicePath, "World"))
		n, err = blockDevice.ReadAt(b[:], sizeBytes-4)
		require.Equal(t, 4, n)
		require.Equal(t, io.EOF, err)

		// Truncating the file should cause reads to fail, not
		// the process to crash.
		require.NoError(t, os.Truncate(blockDevicePath, 12342))
		n, err = blockDevice.ReadAt(b[:], 12340)
		require.Equal(t, 2, n)
		require.Equal(t, io.EOF, err)
	}

	require.NoError(t, blockDevice.Close())
}

func TestNewBlockDeviceFromFileNoZeroInitialize(t *testing.T) {
	// Initialize the file that backs the block device with some
	// contents. These contents should be accessible when the block
	// device is created without the zeroInitialize option set.
	blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")
	f, err := os.OpenFile(blockDevicePath, os.O_CREATE|os.O_WRONLY, 0o666)
	require.NoError(t, err)
	_, err = f.Write([]byte("Hello"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	blockDevice, _, _, err := blockdevice.NewBlockDeviceFromFile(blockDevicePath, 5, false)
	require.NoError(t, err)

	var b [5]byte
	n, err := blockDevice.ReadAt(b[:], 0)
	require.Equal(t, 5, n)
	require.NoError(t, err)
	require.Equal(t, []byte("Hello"), b[:])

	require.NoError(t, blockDevice.Close())
}

func TestNewBlockDeviceFromFileZeroInitialize(t *testing.T) {
	// This test is identical to the previous one, except that the
	// block device is opened with the zeroInitialize option set.
	// This means that the original contents of the file that backs
	// the block device are gone.
	blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")
	f, err := os.OpenFile(blockDevicePath, os.O_CREATE|os.O_WRONLY, 0o666)
	require.NoError(t, err)
	_, err = f.Write([]byte("Hello"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	blockDevice, _, _, err := blockdevice.NewBlockDeviceFromFile(blockDevicePath, 5, true)
	require.NoError(t, err)

	var b [5]byte
	n, err := blockDevice.ReadAt(b[:], 0)
	require.Equal(t, 5, n)
	require.NoError(t, err)
	require.Equal(t, []byte("\x00\x00\x00\x00\x00"), b[:])

	require.NoError(t, blockDevice.Close())
}

func TestNewBlockDeviceFromFileRelativePath(t *testing.T) {
	// Check that we can open block devices with relative file paths.
	tempDir := t.TempDir()

	originalWd, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(tempDir))

	blockDevicePath := "bd_relative"
	blockDevice, _, _, err := blockdevice.NewBlockDeviceFromFile(blockDevicePath, 8, false)
	require.NoError(t, err)
	require.NoError(t, blockDevice.Close())

	_, err = os.Stat(filepath.Join(tempDir, blockDevicePath))
	require.NoError(t, err)

	require.NoError(t, os.Chdir(originalWd))
}
