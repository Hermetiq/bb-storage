package handoff_test

import (
	"context"
	"sync"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/handoff"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type fakeAuthorizer struct {
	err error
}

func (a fakeAuthorizer) Authorize(ctx context.Context, instanceNames []digest.InstanceName) []error {
	errs := make([]error, len(instanceNames))
	for i := range errs {
		errs[i] = a.err
	}
	return errs
}

func TestServerAddHints(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	server := handoff.NewServer(s.holder, "self", map[handoff_pb.StorageType]auth.Authorizer{
		handoff_pb.StorageType_CHUNK:         fakeAuthorizer{},
		handoff_pb.StorageType_ACTION_RESULT: fakeAuthorizer{err: status.Error(codes.PermissionDenied, "Not allowed")},
	})
	ctx := context.Background()
	d := newTestDigest("server")
	request := func(target string, storageType handoff_pb.StorageType) *handoff_pb.AddHintsRequest {
		return &handoff_pb.AddHintsRequest{
			TargetShardKey: target,
			StorageType:    storageType,
			InstanceName:   "",
			DigestFunction: remoteexecution.DigestFunction_SHA256,
			Digests:        []*remoteexecution.Digest{d.GetProto()},
		}
	}

	t.Run("NoTarget", func(t *testing.T) {
		_, err := server.AddHints(ctx, request("", handoff_pb.StorageType_CHUNK))
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No target shard key provided"), err)
	})
	t.Run("Self", func(t *testing.T) {
		_, err := server.AddHints(ctx, request("self", handoff_pb.StorageType_CHUNK))
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "This server cannot hold hints for itself"), err)
	})
	t.Run("NotHandedOff", func(t *testing.T) {
		_, err := server.AddHints(ctx, request("a", handoff_pb.StorageType_CHUNK_MAPPING))
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Storage type CHUNK_MAPPING is not handed off by this server"), err)
	})
	t.Run("Unauthorized", func(t *testing.T) {
		// The hint is checked as the write it follows was.
		_, err := server.AddHints(ctx, request("a", handoff_pb.StorageType_ACTION_RESULT))
		testutil.RequireEqualStatus(t, status.Error(codes.PermissionDenied, "Authorization: Not allowed"), err)
	})
	t.Run("Success", func(t *testing.T) {
		_, err := server.AddHints(ctx, request("a", handoff_pb.StorageType_CHUNK))
		require.NoError(t, err)
		response, err := server.CountHints(ctx, &handoff_pb.CountHintsRequest{TargetShardKey: "a"})
		require.NoError(t, err)
		require.Equal(t, uint64(1), response.Hints)
	})
}

// fakeHandoffClient answers CountHints() from a function.
type fakeHandoffClient struct {
	countHints func(target string) (uint64, error)
}

func (c fakeHandoffClient) AddHints(ctx context.Context, in *handoff_pb.AddHintsRequest, opts ...grpc.CallOption) (*emptypb.Empty, error) {
	panic("not used")
}

func (c fakeHandoffClient) CountHints(ctx context.Context, in *handoff_pb.CountHintsRequest, opts ...grpc.CallOption) (*handoff_pb.CountHintsResponse, error) {
	hints, err := c.countHints(in.TargetShardKey)
	if err != nil {
		return nil, err
	}
	return &handoff_pb.CountHintsResponse{Hints: hints}, nil
}

func TestReadinessChecker(t *testing.T) {
	clock := &manualClock{}
	var lock sync.Mutex
	held := uint64(2)
	rc := handoff.NewReadinessChecker("self", map[string]handoff_pb.HandoffClient{
		"holding": fakeHandoffClient{countHints: func(target string) (uint64, error) {
			require.Equal(t, "self", target)
			lock.Lock()
			defer lock.Unlock()
			return held, nil
		}},
		// Peers that don't answer, or run a stock image, don't
		// hold the server back.
		"down": fakeHandoffClient{countHints: func(target string) (uint64, error) {
			return 0, status.Error(codes.Unavailable, "Peer is down")
		}},
		"stock": fakeHandoffClient{countHints: func(target string) (uint64, error) {
			return 0, status.Error(codes.Unimplemented, "Unknown service")
		}},
	}, clock)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		rc.Run(ctx, nil, nil)
		close(done)
	}()

	// Not ready before the server has served for 15 seconds.
	require.Eventually(t, func() bool { return clock.timerCount() == 1 }, 5*time.Second, time.Millisecond)
	require.False(t, rc.IsReady())
	clock.fireTimer(t, 1)

	// Not ready while a peer holds hints for it.
	clock.fireTimer(t, 2)
	require.Eventually(t, func() bool { return clock.timerCount() >= 3 }, 5*time.Second, time.Millisecond)
	require.False(t, rc.IsReady())

	lock.Lock()
	held = 0
	lock.Unlock()
	clock.fireTimer(t, 3)
	<-done
	require.True(t, rc.IsReady())

	// Once ready, it stays ready.
	lock.Lock()
	held = 5
	lock.Unlock()
	require.True(t, rc.IsReady())
}
