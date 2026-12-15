package configuration_test

import (
	"testing"
	"time"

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
	for _, tc := range []struct {
		name   string
		jitter time.Duration
	}{
		{"ZeroJitter", 0},
		{"NegativeJitter", -time.Second},
		{"PositiveJitter", time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := &pb.BlobAccessConfiguration{
				Backend: &pb.BlobAccessConfiguration_ActionResultExpiring{
					ActionResultExpiring: &pb.ActionResultExpiringBlobAccessConfiguration{
						Backend:               &pb.BlobAccessConfiguration{},
						MinimumTimestamp:      &timestamppb.Timestamp{Seconds: 1641325785},
						MinimumValidity:       durationpb.New(28 * 24 * time.Hour),
						MaximumValidityJitter: durationpb.New(tc.jitter),
					},
				},
			}
			info, backendType, err := creator.NewCustomBlobAccess(nil, config, nestedCreator)
			if tc.jitter < 0 {
				testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum validity jitter cannot be negative"), err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "action_result_expiring", backendType)
			require.NotNil(t, info.BlobAccess)
		})
	}
}
