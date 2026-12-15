package handoff

import (
	"context"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/digest"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"

	"google.golang.org/grpc"
)

// HintSender asks one storage server to hold hints for items of one
// store. Clients that store two copies of every item use it after a
// write that only one of an item's homes stored.
type HintSender struct {
	client      handoff_pb.HandoffClient
	storageType handoff_pb.StorageType
}

// NewHintSender creates a HintSender that calls the Handoff service of
// a storage server.
func NewHintSender(client grpc.ClientConnInterface, storageType handoff_pb.StorageType) *HintSender {
	return &HintSender{
		client:      handoff_pb.NewHandoffClient(client),
		storageType: storageType,
	}
}

// AddHint asks the storage server to copy an item it stores to the
// shard named by targetShardKey, which missed it.
func (hs *HintSender) AddHint(ctx context.Context, targetShardKey string, blobDigest digest.Digest) error {
	_, err := hs.client.AddHints(ctx, &handoff_pb.AddHintsRequest{
		TargetShardKey: targetShardKey,
		StorageType:    hs.storageType,
		InstanceName:   blobDigest.GetInstanceName().String(),
		DigestFunction: blobDigest.GetDigestFunction().GetEnumValue(),
		Digests:        []*remoteexecution.Digest{blobDigest.GetProto()},
	})
	return err
}
