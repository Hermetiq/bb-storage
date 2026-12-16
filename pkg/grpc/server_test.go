package grpc_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	auth_pb "github.com/buildbarn/bb-storage/pkg/proto/auth"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	jmespathpb "github.com/buildbarn/bb-storage/pkg/proto/configuration/jmespath"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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

// peerCredentialsAuthenticationPolicy builds a peer credentials
// authentication policy that uses a non-erroring JMESPath expression.
func peerCredentialsAuthenticationPolicy() *configuration.AuthenticationPolicy {
	return &configuration.AuthenticationPolicy{
		Policy: &configuration.AuthenticationPolicy_PeerCredentialsJmespathExpression{
			PeerCredentialsJmespathExpression: &jmespathpb.Expression{
				Expression: `{"public": @}`,
			},
		},
	}
}

// TestPeerCredentialsRejectsListenAddresses verifies that peer
// credentials authentication is rejected at startup when
// listen_addresses (TCP) is configured, instead of silently
// authenticating remote TCP clients with synthetic UID/GID values.
func TestPeerCredentialsRejectsListenAddresses(t *testing.T) {
	err := bb_grpc.NewServersFromConfigurationAndServe(
		[]*configuration.ServerConfiguration{{
			ListenAddresses:      []string{"127.0.0.1:0"},
			AuthenticationPolicy: peerCredentialsAuthenticationPolicy(),
		}},
		func(grpc.ServiceRegistrar) {},
		nil, nil,
	)
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestPeerCredentialsRejectsTCPFileDescriptor verifies that peer
// credentials authentication is rejected at startup when a
// listen_file_descriptors entry refers to a TCP (non-UNIX) socket.
func TestPeerCredentialsRejectsTCPFileDescriptor(t *testing.T) {
	// Create a TCP listening socket and obtain a file descriptor for it.
	tcpListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer tcpListener.Close()

	tcpFile, err := tcpListener.(*net.TCPListener).File()
	require.NoError(t, err)
	fd := uint32(tcpFile.Fd())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = program.RunLocal(ctx, func(_ context.Context, siblings, _ program.Group) error {
		return bb_grpc.NewServersFromConfigurationAndServe(
			[]*configuration.ServerConfiguration{{
				ListenFileDescriptors: []uint32{fd},
				AuthenticationPolicy:  peerCredentialsAuthenticationPolicy(),
			}},
			func(grpc.ServiceRegistrar) {},
			siblings, nil,
		)
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestPeerCredentialsAcceptsUnixFileDescriptor verifies that peer
// credentials authentication is accepted at startup when a
// listen_file_descriptors entry refers to a UNIX socket. This is a
// regression test ensuring the socket-family validation only rejects
// non-UNIX listeners.
func TestPeerCredentialsAcceptsUnixFileDescriptor(t *testing.T) {
	// Create a UNIX listening socket and obtain a file descriptor for it.
	t.Chdir(t.TempDir())
	unixListener, err := net.Listen("unix", "listen.sock")
	require.NoError(t, err)
	defer unixListener.Close()

	unixFile, err := unixListener.(*net.UnixListener).File()
	require.NoError(t, err)
	defer unixFile.Close()
	fd := uint32(unixFile.Fd())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- program.RunLocal(ctx, func(_ context.Context, siblings, _ program.Group) error {
			err := bb_grpc.NewServersFromConfigurationAndServe(
				[]*configuration.ServerConfiguration{{
					ListenFileDescriptors: []uint32{fd},
					AuthenticationPolicy:  peerCredentialsAuthenticationPolicy(),
				}},
				func(grpc.ServiceRegistrar) {},
				siblings, nil,
			)
			close(ready)
			return err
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
}
