package grpc_test

import (
	"context"
	"net"
	"path/filepath"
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
	"google.golang.org/protobuf/types/known/emptypb"
)

const testBlockingServiceName = "test.BlockingService"

type testBlockingServiceServer interface {
	UnaryCall(ctx context.Context, request *emptypb.Empty) (*emptypb.Empty, error)
}

func testBlockingUnaryCallHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := &emptypb.Empty{}
	if err := dec(request); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(testBlockingServiceServer).UnaryCall(ctx, request)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: "/" + testBlockingServiceName + "/UnaryCall",
	}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(testBlockingServiceServer).UnaryCall(ctx, req.(*emptypb.Empty))
	}
	return interceptor(ctx, request, info, handler)
}

var testBlockingServiceDesc = grpc.ServiceDesc{
	ServiceName: testBlockingServiceName,
	HandlerType: (*testBlockingServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "UnaryCall", Handler: testBlockingUnaryCallHandler},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "test_blocking.proto",
}

type blockingServiceServer struct {
	testBlockingServiceServer
	started        chan struct{}
	ctxDone        chan struct{}
	finishReleased chan struct{}
	finished       chan struct{}
	startedOnce    sync.Once
	ctxDoneOnce    sync.Once
	finishedOnce   sync.Once
}

func (s *blockingServiceServer) UnaryCall(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	s.startedOnce.Do(func() { close(s.started) })
	select {
	case <-ctx.Done():
	case <-time.After(30 * time.Second):
	}
	s.ctxDoneOnce.Do(func() { close(s.ctxDone) })
	<-s.finishReleased
	s.finishedOnce.Do(func() { close(s.finished) })
	return &emptypb.Empty{}, nil
}

func TestNewServersFromConfigurationAndServe_NonGracefulStopWaitsForHandlers(t *testing.T) {
	listenPath := filepath.Join(t.TempDir(), "test.sock")

	started := make(chan struct{})
	ctxDone := make(chan struct{})
	finishReleased := make(chan struct{})
	handlerFinished := make(chan struct{})
	dependencyStarted := make(chan struct{})

	server := &blockingServiceServer{
		started:        started,
		ctxDone:        ctxDone,
		finishReleased: finishReleased,
		finished:       handlerFinished,
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	runLocalDone := make(chan struct{})
	go func() {
		defer close(runLocalDone)
		program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			dependenciesGroup.Go(func(depCtx context.Context, _, _ program.Group) error {
				<-depCtx.Done()
				close(dependencyStarted)
				return nil
			})
			err := bb_grpc.NewServersFromConfigurationAndServe(
				[]*configuration.ServerConfiguration{{
					ListenPaths: []string{listenPath},
					AuthenticationPolicy: &configuration.AuthenticationPolicy{
						Policy: &configuration.AuthenticationPolicy_Allow{
							Allow: &auth_pb.AuthenticationMetadata{},
						},
					},
				}},
				func(s grpc.ServiceRegistrar) {
					s.RegisterService(&testBlockingServiceDesc, server)
				},
				siblingsGroup,
				nil,
			)
			require.NoError(t, err)
			return nil
		})
	}()

	require.Eventually(t, func() bool {
		c, err := net.Dial("unix", listenPath)
		if err != nil {
			return false
		}
		c.Close()
		return true
	}, 5*time.Second, 5*time.Millisecond)

	conn, err := grpc.NewClient(
		"passthrough:///unix",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", listenPath)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	clientCtx, clientCancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(clientCancel)
	go func() {
		conn.Invoke(clientCtx, "/"+testBlockingServiceName+"/UnaryCall", &emptypb.Empty{}, &emptypb.Empty{})
	}()

	require.Eventually(t, func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	}, 5*time.Second, 5*time.Millisecond)

	cancel()

	<-ctxDone

	select {
	case <-dependencyStarted:
		require.Fail(t, "Dependency teardown began while an RPC handler was still running; Stop() did not wait for handlers")
	case <-time.After(300 * time.Millisecond):
	}

	close(finishReleased)

	select {
	case <-handlerFinished:
	case <-dependencyStarted:
		require.Fail(t, "Dependency teardown began before the RPC handler returned")
	}
	<-dependencyStarted
	<-runLocalDone
}
