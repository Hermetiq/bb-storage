package failuredomain_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/failuredomain"
	failuredomain_pb "github.com/buildbarn/bb-storage/pkg/proto/failuredomain"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type fakePeer struct {
	mu     sync.Mutex
	domain string
	err    error
}

func (p *fakePeer) GetFailureDomains(ctx context.Context, in *emptypb.Empty, opts ...grpc.CallOption) (*failuredomain_pb.GetFailureDomainsResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return nil, p.err
	}
	return &failuredomain_pb.GetFailureDomainsResponse{FailureDomain: p.domain}, nil
}

func TestPeerTrackerAndServer(t *testing.T) {
	ctx := context.Background()
	a := &fakePeer{domain: "zone-a"}
	b := &fakePeer{err: status.Error(codes.Unavailable, "Pod is stopped")}
	c := &fakePeer{err: status.Error(codes.Unimplemented, "Unknown service")}
	tracker := failuredomain.NewPeerTracker(map[string]failuredomain_pb.FailureDomainClient{
		"1": a,
		"2": b,
		"3": c,
	}, clock.SystemClock, time.Second)
	server := failuredomain.NewServer("zone-b", tracker)

	// Peers that haven't answered are absent.
	tracker.Refresh(ctx)
	response, err := server.GetFailureDomains(ctx, &emptypb.Empty{})
	require.NoError(t, err)
	require.Equal(t, "zone-b", response.FailureDomain)
	require.Equal(t, map[string]string{"1": "zone-a"}, response.PeerFailureDomains)

	// A peer that goes down keeps the domain it reported last, so
	// that clients starting meanwhile still learn it.
	a.mu.Lock()
	a.err = status.Error(codes.Unavailable, "Pod is stopped")
	a.mu.Unlock()
	b.mu.Lock()
	b.err, b.domain = nil, "zone-b"
	b.mu.Unlock()
	tracker.Refresh(ctx)
	response, err = server.GetFailureDomains(ctx, &emptypb.Empty{})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"1": "zone-a", "2": "zone-b"}, response.PeerFailureDomains)
}

func TestServerWithoutPeers(t *testing.T) {
	response, err := failuredomain.NewServer("zone-a", nil).GetFailureDomains(context.Background(), &emptypb.Empty{})
	require.NoError(t, err)
	require.Equal(t, "zone-a", response.FailureDomain)
	require.Empty(t, response.PeerFailureDomains)
}
