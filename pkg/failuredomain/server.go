package failuredomain

import (
	"context"

	failuredomain_pb "github.com/buildbarn/bb-storage/pkg/proto/failuredomain"

	"google.golang.org/protobuf/types/known/emptypb"
)

type server struct {
	failureDomain string
	peerTracker   *PeerTracker
}

// NewServer creates a FailureDomain service that reports a storage
// server's own failure domain and, if peerTracker is not nil, the
// domains its peers reported.
//
// It needs no authorizer: it reveals zone labels only, and the gRPC
// server's authentication policy still applies.
func NewServer(failureDomain string, peerTracker *PeerTracker) failuredomain_pb.FailureDomainServer {
	return &server{
		failureDomain: failureDomain,
		peerTracker:   peerTracker,
	}
}

func (s *server) GetFailureDomains(ctx context.Context, in *emptypb.Empty) (*failuredomain_pb.GetFailureDomainsResponse, error) {
	response := &failuredomain_pb.GetFailureDomainsResponse{
		FailureDomain: s.failureDomain,
	}
	if s.peerTracker != nil {
		response.PeerFailureDomains = s.peerTracker.GetPeerFailureDomains()
	}
	return response, nil
}
