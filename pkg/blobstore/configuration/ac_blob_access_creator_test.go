package configuration_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/digest"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type stubNestedBlobAccessCreator struct {
	backend blobstore.BlobAccess
}

func (s *stubNestedBlobAccessCreator) NewNestedBlobAccess(_ *pb.BlobAccessConfiguration, _ configuration.BlobAccessCreator) (configuration.BlobAccessInfo, error) {
	return configuration.BlobAccessInfo{
		BlobAccess:      s.backend,
		DigestKeyFormat: digest.KeyWithoutInstance,
	}, nil
}

func TestACBlobAccessCreatorActionResultExpiring(t *testing.T) {
	creator := configuration.NewACBlobAccessCreator(nil, nil, 10000)
	nestedCreator := &stubNestedBlobAccessCreator{
		backend: blobstore.NewErrorBlobAccess(status.Error(codes.Internal, "stub backend")),
	}
	validMinimumTimestamp := &timestamppb.Timestamp{Seconds: 1641325785}
	validMinimumValidity := &durationpb.Duration{Seconds: 28 * 24 * 3600}

	t.Run("ZeroJitterRejected", func(t *testing.T) {
		config := &pb.BlobAccessConfiguration{
			Backend: &pb.BlobAccessConfiguration_ActionResultExpiring{
				ActionResultExpiring: &pb.ActionResultExpiringBlobAccessConfiguration{
					Backend:               &pb.BlobAccessConfiguration{},
					MinimumTimestamp:      validMinimumTimestamp,
					MinimumValidity:       validMinimumValidity,
					MaximumValidityJitter: &durationpb.Duration{Seconds: 0},
				},
			},
		}
		_, _, err := creator.NewCustomBlobAccess(nil, config, nestedCreator)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum validity jitter must be positive"), err)
	})

	t.Run("NegativeJitterRejected", func(t *testing.T) {
		config := &pb.BlobAccessConfiguration{
			Backend: &pb.BlobAccessConfiguration_ActionResultExpiring{
				ActionResultExpiring: &pb.ActionResultExpiringBlobAccessConfiguration{
					Backend:               &pb.BlobAccessConfiguration{},
					MinimumTimestamp:      validMinimumTimestamp,
					MinimumValidity:       validMinimumValidity,
					MaximumValidityJitter: &durationpb.Duration{Seconds: -1},
				},
			},
		}
		_, _, err := creator.NewCustomBlobAccess(nil, config, nestedCreator)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum validity jitter must be positive"), err)
	})

	t.Run("PositiveJitterAccepted", func(t *testing.T) {
		config := &pb.BlobAccessConfiguration{
			Backend: &pb.BlobAccessConfiguration_ActionResultExpiring{
				ActionResultExpiring: &pb.ActionResultExpiringBlobAccessConfiguration{
					Backend:               &pb.BlobAccessConfiguration{},
					MinimumTimestamp:      validMinimumTimestamp,
					MinimumValidity:       validMinimumValidity,
					MaximumValidityJitter: &durationpb.Duration{Seconds: 28 * 24 * 3600},
				},
			},
		}
		info, backendType, err := creator.NewCustomBlobAccess(nil, config, nestedCreator)
		require.NoError(t, err)
		require.Equal(t, "action_result_expiring", backendType)
		require.NotNil(t, info.BlobAccess)
	})
}
