package handoff

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Store gives a hint holder access to one kind of item: the copies
// this storage server holds, and the copies on its peers.
type Store interface {
	// FilterMissing returns which of the digests the target lacks.
	// An error means the target couldn't answer.
	FilterMissing(ctx context.Context, target string, digests []digest.Digest) ([]digest.Digest, error)

	// Copy reads an item from this storage server and writes it to
	// the target. It returns false, and no error, if this server no
	// longer has the item.
	Copy(ctx context.Context, target string, blobDigest digest.Digest) (bool, error)
}

type blobAccessStore[T any] struct {
	local        blobstore.BlobAccess[T]
	targets      map[string]blobstore.BlobAccess[T]
	checkWithGet bool
}

// NewBlobAccessStore creates a Store that reads items from a local
// BlobAccess and writes them to the BlobAccess of the target peer.
//
// When checkWithGet is set, FilterMissing reads each item from the
// target instead of calling FindMissing(), and Copy() is meant for
// stores such as the Action Cache that don't answer FindMissing(). An
// item the target already has, possibly with a different value, is then
// never overwritten.
func NewBlobAccessStore[T any](local blobstore.BlobAccess[T], targets map[string]blobstore.BlobAccess[T], checkWithGet bool) Store {
	return &blobAccessStore[T]{
		local:        local,
		targets:      targets,
		checkWithGet: checkWithGet,
	}
}

func (s *blobAccessStore[T]) getTarget(target string) (blobstore.BlobAccess[T], error) {
	ba, ok := s.targets[target]
	if !ok {
		return nil, status.Errorf(codes.Unavailable, "Shard %#v is not a peer of this storage server", target)
	}
	return ba, nil
}

func (s *blobAccessStore[T]) FilterMissing(ctx context.Context, target string, digests []digest.Digest) ([]digest.Digest, error) {
	ba, err := s.getTarget(target)
	if err != nil {
		return nil, err
	}
	if s.checkWithGet {
		var missing []digest.Digest
		for _, blobDigest := range digests {
			if _, err := ba.Get(ctx, blobDigest); err != nil {
				if status.Code(err) != codes.NotFound {
					return nil, err
				}
				missing = append(missing, blobDigest)
			}
		}
		return missing, nil
	}

	builder := digest.NewSetBuilder(len(digests))
	for _, blobDigest := range digests {
		builder.Add(blobDigest)
	}
	missingSet, err := ba.FindMissing(ctx, builder.Build())
	if err != nil {
		return nil, err
	}
	return missingSet.Items(), nil
}

func (s *blobAccessStore[T]) Copy(ctx context.Context, target string, blobDigest digest.Digest) (bool, error) {
	ba, err := s.getTarget(target)
	if err != nil {
		return false, err
	}
	value, err := s.local.Get(ctx, blobDigest)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return false, nil
		}
		return false, util.StatusWrap(err, "Failed to read item from this storage server")
	}
	if err := ba.Put(ctx, blobDigest, value); err != nil {
		return false, util.StatusWrapf(err, "Failed to write item to shard %#v", target)
	}
	return true, nil
}
