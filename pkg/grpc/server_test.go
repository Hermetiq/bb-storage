package grpc_test

import (
	"context"
	"sync"
	"testing"
	"time"

	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	auth_pb "github.com/buildbarn/bb-storage/pkg/proto/auth"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type blockingAuthenticationServer struct {
	auth_pb.UnimplementedAuthenticationServer
	started   chan struct{}
	cancelled chan struct{}
	release   chan struct{}
}

func (s *blockingAuthenticationServer) Authenticate(ctx context.Context, _ *auth_pb.AuthenticateRequest) (*auth_pb.AuthenticateResponse, error) {
	close(s.started)
	<-ctx.Done()
	close(s.cancelled)
	<-s.release
	return nil, ctx.Err()
}

func TestNonGracefulStopWaitsForHandlers(t *testing.T) {
	// Unix sockets have a platform-dependent path length limit.
	t.Chdir(t.TempDir())
	const socket = "grpc.sock"
	server := &blockingAuthenticationServer{
		started:   make(chan struct{}),
		cancelled: make(chan struct{}),
		release:   make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(server.release) })
	defer release()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ready := make(chan struct{})
	done := make(chan error, 1)
	dependencyStopped := make(chan struct{})
	go func() {
		done <- program.RunLocal(ctx, func(_ context.Context, siblings, dependencies program.Group) error {
			dependencies.Go(func(ctx context.Context, _, _ program.Group) error {
				<-ctx.Done()
				close(dependencyStopped)
				return nil
			})
			if err := bb_grpc.NewServersFromConfigurationAndServe(
				[]*configuration.ServerConfiguration{{
					ListenPaths: []string{socket},
					AuthenticationPolicy: &configuration.AuthenticationPolicy{
						Policy: &configuration.AuthenticationPolicy_Allow{Allow: &auth_pb.AuthenticationMetadata{}},
					},
				}},
				func(s grpc.ServiceRegistrar) { auth_pb.RegisterAuthenticationServer(s, server) },
				siblings, nil,
			); err != nil {
				return err
			}
			close(ready)
			return nil
		})
	}()
	deadline := time.After(10 * time.Second)
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("server exited during startup: %v", err)
	case <-deadline:
		t.Fatal("server did not start")
	}

	conn, err := grpc.NewClient("unix:"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	go auth_pb.NewAuthenticationClient(conn).Authenticate(t.Context(), &auth_pb.AuthenticateRequest{})
	select {
	case <-server.started:
	case <-deadline:
		t.Fatal("handler did not start")
	}
	cancel()
	select {
	case <-server.cancelled:
	case <-deadline:
		t.Fatal("shutdown did not cancel the RPC")
	}
	select {
	case <-dependencyStopped:
		t.Fatal("dependency stopped while the cancelled handler was still running")
	case <-time.After(300 * time.Millisecond):
	}

	release()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-deadline:
		t.Fatal("shutdown did not complete after the handler returned")
	}
}
