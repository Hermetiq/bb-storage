package handoff_test

import (
	"context"
	"sync"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/digest"
	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/handoff"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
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

func (fakeHandoffClient) AddHints(ctx context.Context, in *handoff_pb.AddHintsRequest, opts ...grpc.CallOption) (*emptypb.Empty, error) {
	panic("not used")
}

func (c fakeHandoffClient) CountHints(ctx context.Context, in *handoff_pb.CountHintsRequest, opts ...grpc.CallOption) (*handoff_pb.CountHintsResponse, error) {
	hints, err := c.countHints(in.TargetShardKey)
	if err != nil {
		return nil, err
	}
	return &handoff_pb.CountHintsResponse{Hints: hints}, nil
}

func TestHintsForAddedPodDoNotHoldItBack(t *testing.T) {
	// A pod is added while this server keeps running with its old peer
	// list. Clients that know the new pod leave hints for it. This
	// server can't deliver them, so it must refuse them: if it held
	// them, the new pod could never become ready after a restart.
	s := newHolderSetup(t, false, 1)
	stop := s.run()
	defer stop()
	server := handoff.NewServer(s.holder, "self", map[handoff_pb.StorageType]auth.Authorizer{
		handoff_pb.StorageType_CHUNK: fakeAuthorizer{},
	})
	ctx := context.Background()
	addHints := func(target, name string) error {
		_, err := server.AddHints(ctx, &handoff_pb.AddHintsRequest{
			TargetShardKey: target,
			StorageType:    handoff_pb.StorageType_CHUNK,
			DigestFunction: remoteexecution.DigestFunction_SHA256,
			Digests:        []*remoteexecution.Digest{newTestDigest(name).GetProto()},
		})
		return err
	}
	testutil.RequireEqualStatus(t,
		status.Error(codes.FailedPrecondition, "Shard \"added\" is not a peer of this storage server, so hints for it can't be delivered"),
		addHints("added", "for added pod"))

	clock := &manualClock{}
	rc := handoff.NewReadinessChecker("added", map[string]handoff_pb.HandoffClient{
		"self": fakeHandoffClient{countHints: func(target string) (uint64, error) {
			response, err := server.CountHints(ctx, &handoff_pb.CountHintsRequest{TargetShardKey: target})
			if err != nil {
				return 0, err
			}
			return response.Hints, nil
		}},
	}, clock)
	go rc.Run(ctx, nil, nil)
	clock.fireTimer(t, 1)
	require.Eventually(t, rc.IsReady, 5*time.Second, time.Millisecond)

	// The refused hint takes no room from hints that can be delivered.
	s.peers["a"].setDown(true)
	require.NoError(t, addHints("a", "for known peer"))
	require.Equal(t, uint64(1), s.holder.CountHints("a"))
}

func TestReadyAfterServingOutlastsReconnecting(t *testing.T) {
	// The longest a client may take to reach a restarted server: one
	// connection attempt that gets no answer, followed by the backoff
	// with all of its jitter. A connection attempt may take as long as
	// the backoff if that is longer.
	longestBackoff := time.Duration(float64(bb_grpc.MaximumReconnectBackoff) * (1 + backoff.DefaultConfig.Jitter))
	require.Greater(t, handoff.ReadyAfterServing, max(bb_grpc.MinimumConnectTimeout, longestBackoff)+longestBackoff)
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

	// Not ready before the server has served for ReadyAfterServing.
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
