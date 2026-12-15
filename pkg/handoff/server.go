package handoff

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/digest"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type server struct {
	handoff_pb.UnimplementedHandoffServer

	holder         *HintHolder
	self           string
	putAuthorizers map[handoff_pb.StorageType]auth.Authorizer
}

// NewServer creates a gRPC server for the Handoff service, which lets
// clients leave hints with this storage server, and lets peers ask how
// many hints it holds for them.
//
// A hint is accepted only from a client that may write the items it
// names: AddHints() is checked with the put authorizer of the hint's
// store, as the write it follows was.
func NewServer(holder *HintHolder, self string, putAuthorizers map[handoff_pb.StorageType]auth.Authorizer) handoff_pb.HandoffServer {
	return &server{
		holder:         holder,
		self:           self,
		putAuthorizers: putAuthorizers,
	}
}

func (s *server) AddHints(ctx context.Context, request *handoff_pb.AddHintsRequest) (*emptypb.Empty, error) {
	target := request.TargetShardKey
	if target == "" {
		return nil, status.Error(codes.InvalidArgument, "No target shard key provided")
	}
	if target == s.self {
		return nil, status.Error(codes.InvalidArgument, "This server cannot hold hints for itself")
	}
	authorizer, ok := s.putAuthorizers[request.StorageType]
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "Storage type %s is not handed off by this server", request.StorageType)
	}
	if len(request.Digests) == 0 {
		return &emptypb.Empty{}, nil
	}

	instanceName, err := digest.NewInstanceName(request.InstanceName)
	if err != nil {
		return nil, util.StatusWrapf(err, "Invalid instance name %#v", request.InstanceName)
	}
	digestFunction, err := instanceName.GetDigestFunction(request.DigestFunction, len(request.Digests[0].GetHash()))
	if err != nil {
		return nil, err
	}
	if err := auth.AuthorizeSingleInstanceName(ctx, authorizer, instanceName); err != nil {
		return nil, util.StatusWrap(err, "Authorization")
	}
	digests := make([]digest.Digest, 0, len(request.Digests))
	for _, digestMessage := range request.Digests {
		blobDigest, err := digestFunction.NewDigestFromProto(digestMessage)
		if err != nil {
			return nil, err
		}
		digests = append(digests, blobDigest)
	}
	if err := s.holder.AddHints(target, request.StorageType, digests); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *server) CountHints(ctx context.Context, request *handoff_pb.CountHintsRequest) (*handoff_pb.CountHintsResponse, error) {
	if request.TargetShardKey == "" {
		return nil, status.Error(codes.InvalidArgument, "No target shard key provided")
	}
	return &handoff_pb.CountHintsResponse{
		Hints: s.holder.CountHints(request.TargetShardKey),
	}, nil
}
