package configuration_test

import (
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestActionResultExpiringConfiguration(t *testing.T) {
	creator := configuration.NewACBlobAccessCreator(nil, nil, 10000)
	for _, tc := range []struct {
		name   string
		jitter time.Duration
	}{
		{"ZeroJitter", 0},
		{"NegativeJitter", -time.Second},
		{"PositiveJitter", time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := parseBlobAccessConfiguration(t, `{
				"actionResultExpiring": {
					"backend": {"error": {"code": 13}},
					"minimumTimestamp": "2022-01-04T19:49:45Z",
					"minimumValidity": "2419200s"
				}
			}`)
			config.GetActionResultExpiring().MaximumValidityJitter = durationpb.New(tc.jitter)
			info, err := configuration.NewBlobAccessFromConfiguration(noopGroup{}, config, creator)
			if tc.jitter < 0 {
				testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum validity jitter cannot be negative"), err)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, info.BlobAccess)
		})
	}
}
