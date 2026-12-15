package configuration

import (
	"github.com/buildbarn/bb-storage/pkg/blobstore/sharding"
	"github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	failuredomain_pb "github.com/buildbarn/bb-storage/pkg/proto/failuredomain"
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
