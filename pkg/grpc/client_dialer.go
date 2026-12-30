package grpc

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
)

// ClientDialer is a function type that corresponds with the prototype
// of grpc.DialContext(). It can be used to override the dialer function
// that is invoked by BaseClientFactory.
//
// While grpc.DialContext() returns a *grpc.ClientConn, this function
// type returns grpc.ClientConnInterface to make it possible to wrap
// gRPC client connections.
type ClientDialer func(ctx context.Context, target string, opts ...grpc.DialOption) (grpc.ClientConnInterface, error)

// MaximumReconnectBackoff is the longest a client waits before trying
// to connect to a server again after a connection attempt failed.
//
// Hermetiq fork: gRPC's default is 120 seconds, so after a storage pod
// restarts, a client may not try it again for over a minute. Storage
// servers that keep two copies of every item report themselves ready
// only after serving for longer than a client may take to reconnect, so
// that every client reaches a restarted pod before the next pod of a
// rolling restart stops.
const MaximumReconnectBackoff = 10 * time.Second

// MinimumConnectTimeout is how long a connection attempt may take. It is
// gRPC's default. A client that gets no answer at all spends this time
// before its backoff starts.
const MinimumConnectTimeout = 20 * time.Second

// BaseClientDialer is a ClientDialer that simply calls gRPC's
// DialContext() function, with the reconnect backoff capped at
// MaximumReconnectBackoff.
func BaseClientDialer(ctx context.Context, target string, opts ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	backoffConfiguration := backoff.DefaultConfig
	backoffConfiguration.MaxDelay = MaximumReconnectBackoff
	return grpc.DialContext( //nolint:staticcheck // SA1019: grpc.NewClient changes default resolver from passthrough to dns and drops ctx.
		ctx,
		target,
		append(
			[]grpc.DialOption{
				grpc.WithConnectParams(grpc.ConnectParams{
					Backoff:           backoffConfiguration,
					MinConnectTimeout: MinimumConnectTimeout,
				}),
			},
			opts...,
		)...,
	)
}
