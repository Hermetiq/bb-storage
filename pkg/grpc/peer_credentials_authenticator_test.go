package grpc_test

import (
	"context"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/jmespath"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func TestPeerCredentialsAuthenticator(t *testing.T) {
	ctx := context.Background()

	authenticator := grpc.NewPeerCredentialsAuthenticator(jmespath.MustCompile("{\"public\": @}"))

	t.Run("NoGRPC", func(t *testing.T) {
		// Authenticator is used outside of gRPC, meaning it cannot
		// extract peer state information.
		_, err := authenticator.Authenticate(ctx)
		testutil.RequireEqualStatus(t, status.Error(codes.Unauthenticated, "Connection was not established using gRPC"), err)
	})

	t.Run("NoPeerAuthInfo", func(t *testing.T) {
		// Connection that was not established over a UNIX socket.
		_, err := authenticator.Authenticate(peer.NewContext(ctx, &peer.Peer{}))
		testutil.RequireEqualStatus(t, status.Error(codes.Unauthenticated, "Connection was not established over a UNIX socket"), err)
	})

	t.Run("Success", func(t *testing.T) {
		// Connection that was established over a UNIX socket.
		actualMetadata, err := authenticator.Authenticate(
			peer.NewContext(
				ctx,
				&peer.Peer{
					AuthInfo: grpc.PeerAuthInfo{
						UID:    1000,
						Groups: []uint32{100, 12, 42},
					},
				},
			),
		)
		require.NoError(t, err)
		require.Equal(t, map[string]any{
			"public": map[string]any{
				"uid":    1000.0,
				"groups": []any{100.0, 12.0, 42.0},
			},
		}, actualMetadata.GetRaw())
	})

	t.Run("NumericExpressions", func(t *testing.T) {
		// Peer credentials are exposed as JMESPath numbers. Numeric
		// equality, ordering, contains(...) and numeric built-in
		// functions must evaluate against UID and groups. These
		// expressions silently mis-evaluate or error when the values
		// are passed as uint32 instead of float64. Results are wrapped
		// in the "public" field, which is a google.protobuf.Value that
		// accepts arbitrary JSON.
		for _, c := range []struct {
			name       string
			uid        uint32
			groups     []uint32
			expression string
			expected   any
		}{
			{
				name:       "UIDEquality",
				uid:        1000,
				groups:     []uint32{100, 12, 42},
				expression: "{\"public\": uid == `1000`}",
				expected:   map[string]any{"public": true},
			},
			{
				name:       "ZeroUIDEquality",
				uid:        0,
				groups:     []uint32{},
				expression: "{\"public\": uid == `0`}",
				expected:   map[string]any{"public": true},
			},
			{
				name:       "ContainsGroup",
				uid:        1000,
				groups:     []uint32{100, 12, 42},
				expression: "{\"public\": contains(groups, `100`)}",
				expected:   map[string]any{"public": true},
			},
			{
				name:       "MaxFunction",
				uid:        1000,
				groups:     []uint32{100, 12, 42},
				expression: "{\"public\": max(groups)}",
				expected:   map[string]any{"public": 100.0},
			},
			{
				name:       "ExclusionDeniesExcludedUID",
				uid:        1337,
				groups:     []uint32{100},
				expression: "{\"public\": uid != `1337`}",
				expected:   map[string]any{"public": false},
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				authenticator := grpc.NewPeerCredentialsAuthenticator(jmespath.MustCompile(c.expression))
				actualMetadata, err := authenticator.Authenticate(
					peer.NewContext(ctx, &peer.Peer{
						AuthInfo: grpc.PeerAuthInfo{
							UID:    c.uid,
							Groups: c.groups,
						},
					}),
				)
				require.NoError(t, err)
				require.Equal(t, c.expected, actualMetadata.GetRaw())
			})
		}
	})
}
