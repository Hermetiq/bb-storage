package blockdevice_test

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blockdevice"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blockdevice"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestNewBlockDeviceFromConfigurationFile happy path: a valid
// configuration must continue to produce a usable memory mapped block
// device, with sectorCount*sectorSizeBytes matching the size of the
// file on disk. This guards against regressions introduced by the size
// validation logic.
func TestNewBlockDeviceFromConfigurationFile(t *testing.T) {
	blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")
	const desiredSizeBytes = int64(123456)
	cfg := &pb.Configuration{
		Source: &pb.Configuration_File{
			File: &pb.FileConfiguration{
				Path:      blockDevicePath,
				SizeBytes: desiredSizeBytes,
			},
		},
	}

	blockDevice, sectorSizeBytes, sectorCount, err := blockdevice.NewBlockDeviceFromConfiguration(cfg, true)
	require.NoError(t, err)

	require.LessOrEqual(t, 512, sectorSizeBytes)
	require.Equal(t, 0, sectorSizeBytes&(sectorSizeBytes-1))
	require.Equal(t, (desiredSizeBytes+int64(sectorSizeBytes)-1)/int64(sectorSizeBytes), sectorCount)

	n, err := blockDevice.WriteAt([]byte("Hello"), 100)
	require.Equal(t, 5, n)
	require.NoError(t, err)

	var b [16]byte
	n, err = blockDevice.ReadAt(b[:], 96)
	require.Equal(t, 16, n)
	require.NoError(t, err)
	require.Equal(t, []byte("\x00\x00\x00\x00Hello\x00\x00\x00\x00\x00\x00\x00"), b[:])

	require.NoError(t, blockDevice.Close())
}

// TestNewBlockDeviceFromConfigurationFileNegativeSize ensures that a
// negative size_bytes is rejected on every platform with an explicit,
// actionable error, instead of being silently converted to a wrong int.
func TestNewBlockDeviceFromConfigurationFileNegativeSize(t *testing.T) {
	cfg := &pb.Configuration{
		Source: &pb.Configuration_File{
			File: &pb.FileConfiguration{
				Path:      filepath.Join(t.TempDir(), "blockdevice"),
				SizeBytes: -1,
			},
		},
	}

	_, _, _, err := blockdevice.NewBlockDeviceFromConfiguration(cfg, false)
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "cannot be memory mapped")
}

// TestNewBlockDeviceFromConfigurationFileTooLargeForPlatform checks that
// 32-bit platforms reject configured sizes that cannot fit in a native int. Previously the size was silently truncated, causing
// the memory map to cover only a fraction of the device while the full
// geometry was reported to callers. It must now be rejected at startup
// with an actionable error.
//
// On 64-bit platforms the upper bound can never be reached (an int64
// cannot exceed math.MaxInt), so this test is skipped there.
func TestNewBlockDeviceFromConfigurationFileTooLargeForPlatform(t *testing.T) {
	if strconv.IntSize != 32 {
		t.Skip("This test only validates the truncation guard on 32-bit platforms")
	}

	cfg := &pb.Configuration{
		Source: &pb.Configuration_File{
			File: &pb.FileConfiguration{
				Path:      filepath.Join(t.TempDir(), "blockdevice"),
				SizeBytes: int64(8) << 30, // 8 GiB
			},
		},
	}

	_, _, _, err := blockdevice.NewBlockDeviceFromConfiguration(cfg, false)
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "cannot be memory mapped")
	require.True(t, strings.HasPrefix(status.Convert(err).Message(), "Failed to use size for block device file"))
}

func TestNewBlockDeviceFromFileRoundedSizeOverflow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "blockdevice")
	require.NoError(t, os.WriteFile(path, []byte("existing data"), 0o600))

	_, _, _, err := blockdevice.NewBlockDeviceFromFile(path, math.MaxInt, true)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "existing data", string(data))
}

// TestNewBlockDeviceFromConfigurationFileZeroSize ensures that a
// size_bytes of zero is rejected at validation with an explicit,
// actionable error, instead of failing later at mmap(2) with a
// confusing "invalid argument" errno. A zero-length mapping is
// rejected by mmap(2) with EINVAL on Linux, FreeBSD and macOS.
func TestNewBlockDeviceFromConfigurationFileZeroSize(t *testing.T) {
	cfg := &pb.Configuration{
		Source: &pb.Configuration_File{
			File: &pb.FileConfiguration{
				Path:      filepath.Join(t.TempDir(), "blockdevice"),
				SizeBytes: 0,
			},
		},
	}

	_, _, _, err := blockdevice.NewBlockDeviceFromConfiguration(cfg, false)
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "cannot be memory mapped")
}

// TestNewBlockDeviceFromFileZeroSize ensures that a direct call to
// NewBlockDeviceFromFile with a zero size is rejected with a clear
// FailedPrecondition error, rather than reaching mmap(2) and failing
// with EINVAL.
func TestNewBlockDeviceFromFileZeroSize(t *testing.T) {
	blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")

	_, _, _, err := blockdevice.NewBlockDeviceFromFile(blockDevicePath, 0, true)
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "not positive")
}

// TestNewBlockDeviceFromFileZeroSizePreservesExistingFile verifies that
// rejecting a zero size in NewBlockDeviceFromFile happens before any
// Ftruncate call, so the contents of an existing file are preserved and
// are not truncated to zero. This guards against data loss on the
// failing startup path for both the zeroInitialize and
// non-zeroInitialize cases.
func TestNewBlockDeviceFromFileZeroSizePreservesExistingFile(t *testing.T) {
	for _, zeroInitialize := range []bool{false, true} {
		t.Run(fmt.Sprintf("zeroInitialize=%v", zeroInitialize), func(t *testing.T) {
			blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")
			require.NoError(t, os.WriteFile(blockDevicePath, []byte("existing data"), 0o600))

			_, _, _, err := blockdevice.NewBlockDeviceFromFile(blockDevicePath, 0, zeroInitialize)
			require.Error(t, err)
			require.Equal(t, codes.FailedPrecondition, status.Code(err))

			data, err := os.ReadFile(blockDevicePath)
			require.NoError(t, err)
			require.Equal(t, "existing data", string(data))
		})
	}
}
