package zstd

import (
	"github.com/buildbarn/bb-storage/pkg/clock"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/zstd"
	"github.com/klauspost/compress/zstd"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewPoolFromConfiguration creates a Pool from a protobuf configuration
// message. If the configuration is nil, an unbounded pool with default
// options is returned. The returned pool is always wrapped with metrics.
//
// A non-nil configuration must specify strictly positive
// maximum_encoders and maximum_decoders. Zero or negative values are
// rejected with InvalidArgument, as a zero would create a zero-capacity
// semaphore on which every acquire blocks indefinitely, while a
// negative value would panic at construction time.
func NewPoolFromConfiguration(config *configuration.PoolConfiguration) (Pool, error) {
	var pool Pool
	if config == nil {
		pool = NewUnboundedPool(
			[]zstd.EOption{zstd.WithEncoderConcurrency(1)},
			[]zstd.DOption{zstd.WithDecoderConcurrency(1)},
		)
	} else {
		if config.MaximumEncoders <= 0 || config.MaximumDecoders <= 0 {
			return nil, status.Errorf(codes.InvalidArgument,
				"zstd_pool.maximum_encoders and zstd_pool.maximum_decoders must be greater than zero, got %d and %d",
				config.MaximumEncoders, config.MaximumDecoders)
		}

		encoderOptions := []zstd.EOption{
			zstd.WithEncoderConcurrency(1),
		}
		if config.EncoderWindowSizeBytes != 0 {
			encoderOptions = append(encoderOptions, zstd.WithWindowSize(int(config.EncoderWindowSizeBytes)))
		}
		if config.EncoderLevel != 0 {
			encoderOptions = append(encoderOptions, zstd.WithEncoderLevel(zstd.EncoderLevel(config.EncoderLevel)))
		}

		decoderOptions := []zstd.DOption{
			zstd.WithDecoderConcurrency(1),
		}
		if config.DecoderWindowSizeBytes != 0 {
			decoderOptions = append(decoderOptions, zstd.WithDecoderMaxWindow(uint64(config.DecoderWindowSizeBytes)))
		}

		pool = NewBoundedPool(
			config.MaximumEncoders,
			config.MaximumDecoders,
			encoderOptions,
			decoderOptions,
		)
	}

	return NewMetricsPool(pool, clock.SystemClock, "ZstdPool"), nil
}
