package configuration

import (
	"github.com/buildbarn/bb-storage/pkg/blobstore/sharding"
	"github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/handoff"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	failuredomain_pb "github.com/buildbarn/bb-storage/pkg/proto/failuredomain"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// newFailureDomainSourceFromConfiguration creates the source of a
// sharding shard's failure domain. It returns the domain name when the
// configuration fixes it, and a FailureDomainSource when the domain
// must be asked for. Neither means the domain isn't known, which makes
// the shard a failure domain of its own.
func newFailureDomainSourceFromConfiguration(configuration *pb.FailureDomainSourceConfiguration, grpcClientFactory grpc.ClientFactory, terminationGroup program.Group) (string, sharding.FailureDomainSource, error) {
	if configuration == nil {
		return "", nil, nil
	}
	switch source := configuration.Source.(type) {
	case *pb.FailureDomainSourceConfiguration_Name:
		return source.Name, nil, nil
	case *pb.FailureDomainSourceConfiguration_Grpc:
		if grpcClientFactory == nil {
			return "", nil, status.Error(codes.InvalidArgument, "Asking shards for their failure domains requires a gRPC client factory")
		}
		client, err := grpcClientFactory.NewClientFromConfiguration(source.Grpc, terminationGroup)
		if err != nil {
			return "", nil, util.StatusWrap(err, "Failed to create failure domain client")
		}
		return "", sharding.NewGRPCFailureDomainSource(failuredomain_pb.NewFailureDomainClient(client)), nil
	default:
		return "", nil, status.Error(codes.InvalidArgument, "Configuration did not contain a supported failure domain source")
	}
}

// newHintSenderFromConfiguration creates the client with which to ask a
// shard's storage server to hold hints. The storage server serves the
// Handoff service beside its stores, so the client reuses the shard's
// gRPC backend configuration, or failing that, the configuration with
// which the shard is asked for its failure domain. A shard reached
// neither way can't be asked to hold hints, and nil is returned.
func newHintSenderFromConfiguration(shard *pb.ShardingBlobAccessConfiguration_Shard, storageType handoff_pb.StorageType, grpcClientFactory grpc.ClientFactory, terminationGroup program.Group) (sharding.HintSender, error) {
	clientConfiguration := shard.GetBackend().GetGrpc().GetClient()
	if clientConfiguration == nil {
		clientConfiguration = shard.GetFailureDomain().GetGrpc()
	}
	if clientConfiguration == nil || grpcClientFactory == nil {
		return nil, nil
	}
	client, err := grpcClientFactory.NewClientFromConfiguration(clientConfiguration, terminationGroup)
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to create handoff client")
	}
	return handoff.NewHintSender(client, storageType), nil
}
