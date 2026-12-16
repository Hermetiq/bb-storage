package lossymap_test

import (
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blockdevice"
	"github.com/buildbarn/bb-storage/pkg/lossymap"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	blockdevice_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blockdevice"
	configuration_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/lossymap"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// stubRecordArrayFactory implements lossymap.RecordArrayFactory for
// testing NewHashMapFromConfiguration without requiring real block
// device backed record arrays. The in-memory path returns a real
// lossymap.NewSimpleRecordArray of the requested size, while the
// block-device path returns a minimal stub that is only needed to
// satisfy the interface.
//
// When the block-device backend is exercised, the block device that
// NewHashMapFromConfiguration opens internally is captured in the
// blockDevice field. Tests use it to close the underlying file handle
// so that t.TempDir() cleanup does not fail on Windows, where open
// file handles prevent deletion.
type stubRecordArrayFactory struct {
	blockDeviceBackedRecordSize int
	blockDevice                 blockdevice.BlockDevice
}

func (f *stubRecordArrayFactory) GetBlockDeviceBackedRecordSize() int {
	return f.blockDeviceBackedRecordSize
}

func (f *stubRecordArrayFactory) NewInMemoryRecordArray(entries int) lossymap.RecordArray[int, int, struct{}] {
	return lossymap.NewSimpleRecordArray[int, int](entries)
}

func (f *stubRecordArrayFactory) NewBlockDeviceBackedRecordArray(blockDevice blockdevice.BlockDevice) lossymap.RecordArray[int, int, struct{}] {
	f.blockDevice = blockDevice
	return lossymap.NewSimpleRecordArray[int, int](0)
}

func hashKey(k *lossymap.RecordKey[int]) uint64 { return uint64(k.Key) }
func compareValues(a, b *int) int               { return *a - *b }

func TestNewHashMapFromConfigurationInMemoryZeroEntries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries uint64
	}{
		{"ExplicitZero", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &configuration_pb.HashMapConfiguration{
				Backend: &configuration_pb.HashMapConfiguration_InMemory_{
					InMemory: &configuration_pb.HashMapConfiguration_InMemory{Entries: tc.entries},
				},
				MaximumGetAttempts: 16,
				MaximumPutAttempts: 64,
			}
			_, _, err := lossymap.NewHashMapFromConfiguration[int, int, struct{}](
				cfg, "test", &stubRecordArrayFactory{blockDeviceBackedRecordSize: 66},
				hashKey, compareValues, false,
			)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Hash map must have room for at least one record"), err)
		})
	}
}

func TestNewHashMapFromConfigurationInMemoryValid(t *testing.T) {
	for _, entries := range []uint64{1, 2, 3, 4, 13} {
		t.Run(fmt.Sprintf("Entries%d", entries), func(t *testing.T) {
			cfg := &configuration_pb.HashMapConfiguration{
				Backend: &configuration_pb.HashMapConfiguration_InMemory_{
					InMemory: &configuration_pb.HashMapConfiguration_InMemory{Entries: entries},
				},
				MaximumGetAttempts: 1,
				MaximumPutAttempts: 1,
			}
			m, syncer, err := lossymap.NewHashMapFromConfiguration[int, int, struct{}](
				cfg, "test", &stubRecordArrayFactory{blockDeviceBackedRecordSize: 66},
				hashKey, compareValues, false,
			)
			require.NoError(t, err)
			require.NotNil(t, m)
			require.Nil(t, syncer)

			_, err = m.Get(42, struct{}{})
			testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "Record not found"), err)
		})
	}
}

func TestNewHashMapFromConfigurationNoBackend(t *testing.T) {
	cfg := &configuration_pb.HashMapConfiguration{
		MaximumGetAttempts: 16,
		MaximumPutAttempts: 64,
	}
	_, _, err := lossymap.NewHashMapFromConfiguration[int, int, struct{}](
		cfg, "test", &stubRecordArrayFactory{blockDeviceBackedRecordSize: 66},
		hashKey, compareValues, false,
	)
	testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No backend provided"), err)
}

func TestNewHashMapFromConfigurationNilConfig(t *testing.T) {
	_, _, err := lossymap.NewHashMapFromConfiguration[int, int, struct{}](
		nil, "test", &stubRecordArrayFactory{blockDeviceBackedRecordSize: 66},
		hashKey, compareValues, false,
	)
	testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No configuration provided"), err)
}

func TestNewHashMapFromConfigurationProbeLimitsRegression(t *testing.T) {
	for _, tc := range []struct {
		name    string
		get     uint32
		put     int64
		message string
	}{
		{"BothOmitted", 0, 0, "Maximum get attempts must be positive"},
		{"GetOmitted", 0, 64, "Maximum get attempts must be positive"},
		{"PutOmitted", 16, 0, "Maximum put attempts must be positive"},
		{"NegativePut", 16, -1, "Maximum put attempts must be positive"},
		{"GetExceedsCounter", 256, 64, "Maximum get attempts exceeds the supported range"},
		{"PutExceedsCounter", 16, math.MaxInt64, "Maximum put attempts exceeds the supported range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &configuration_pb.HashMapConfiguration{
				Backend: &configuration_pb.HashMapConfiguration_InMemory_{
					InMemory: &configuration_pb.HashMapConfiguration_InMemory{Entries: 13},
				},
				MaximumGetAttempts: tc.get,
				MaximumPutAttempts: tc.put,
			}
			_, _, err := lossymap.NewHashMapFromConfiguration[int, int, struct{}](
				cfg, "test", &stubRecordArrayFactory{blockDeviceBackedRecordSize: 66},
				hashKey, compareValues, false,
			)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, tc.message), err)
		})
	}
}

func TestNewHashMapFromConfigurationOnBlockDeviceZeroRecords(t *testing.T) {
	blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")
	cfg := &configuration_pb.HashMapConfiguration{
		Backend: &configuration_pb.HashMapConfiguration_OnBlockDevice{
			OnBlockDevice: &blockdevice_pb.Configuration{
				Source: &blockdevice_pb.Configuration_File{
					File: &blockdevice_pb.FileConfiguration{
						Path:      blockDevicePath,
						SizeBytes: 123456,
					},
				},
			},
		},
		MaximumGetAttempts: 16,
		MaximumPutAttempts: 64,
	}
	// Use a record size larger than the block device to force
	// recordCount to be zero through integer division.
	factory := &stubRecordArrayFactory{blockDeviceBackedRecordSize: math.MaxInt}
	_, _, err := lossymap.NewHashMapFromConfiguration[int, int, struct{}](
		cfg, "test", factory,
		hashKey, compareValues, false,
	)
	if factory.blockDevice != nil {
		t.Cleanup(func() { require.NoError(t, factory.blockDevice.Close()) })
	}
	testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Hash map must have room for at least one record"), err)
}

func TestNewHashMapFromConfigurationOnBlockDeviceValid(t *testing.T) {
	blockDevicePath := filepath.Join(t.TempDir(), "blockdevice")
	cfg := &configuration_pb.HashMapConfiguration{
		Backend: &configuration_pb.HashMapConfiguration_OnBlockDevice{
			OnBlockDevice: &blockdevice_pb.Configuration{
				Source: &blockdevice_pb.Configuration_File{
					File: &blockdevice_pb.FileConfiguration{
						Path:      blockDevicePath,
						SizeBytes: 123456,
					},
				},
			},
		},
		MaximumGetAttempts: 16,
		MaximumPutAttempts: 64,
	}
	factory := &stubRecordArrayFactory{blockDeviceBackedRecordSize: 66}
	m, syncer, err := lossymap.NewHashMapFromConfiguration[int, int, struct{}](
		cfg, "test", factory,
		hashKey, compareValues, false,
	)
	require.NoError(t, err)
	require.NotNil(t, m)
	require.NotNil(t, syncer)
	require.NoError(t, syncer())
	t.Cleanup(func() { require.NoError(t, factory.blockDevice.Close()) })
}
