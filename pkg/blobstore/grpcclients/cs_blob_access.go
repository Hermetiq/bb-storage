package grpcclients

import (
	"context"
	"slices"
	"sync"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/eviction"
	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sync/errgroup"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type csBlobAccess struct {
	blobstore.NonPrefetchingBlobAccess
	contentAddressableStorageClient remoteexecution.ContentAddressableStorageClient
	capabilitiesClient              remoteexecution.CapabilitiesClient
	preferCompression               bool

	// Whether the server supports ZSTD compression, by instance
	// name. Servers may return different capabilities for each of
	// them.
	lock        sync.RWMutex
	zstdSupport map[digest.InstanceName]bool
	evictionSet eviction.Set[digest.InstanceName]
}

// maximumCachedInstanceNames is the number of instance names for which
// csBlobAccess remembers whether the server supports compression.
// Instance names are chosen by clients, so their number must be limited.
const maximumCachedInstanceNames = 1000

// NewCSBlobAccess creates a BlobAccess handle that relays any requests
// to a gRPC service that implements the
// remoteexecution.ContentAddressableStorage services. Those are the
// services that Bazel uses to access blobs stored in the Content
// Addressable Storage.
//
// If preferCompression is true, the client will use ZSTD compression
// for operations if the server supports it.
func NewCSBlobAccess(client grpc.ClientConnInterface, preferCompression bool) blobstore.BlobAccess[*chunk.Chunk] {
	return &csBlobAccess{
		contentAddressableStorageClient: remoteexecution.NewContentAddressableStorageClient(client),
		capabilitiesClient:              remoteexecution.NewCapabilitiesClient(client),
		preferCompression:               preferCompression,
		zstdSupport:                     map[digest.InstanceName]bool{},
		evictionSet:                     eviction.NewFIFOSet[digest.InstanceName](),
	}
}

// shouldUseZSTDCompression checks if ZSTD compression should be used.
// It calls GetCapabilities() to negotiate compression support if this
// hasn't been done for the digest's instance name.
func (ba *csBlobAccess) shouldUseZSTDCompression(ctx context.Context, digest digest.Digest) (bool, error) {
	if !ba.preferCompression {
		return false, nil
	}

	instanceName := digest.GetInstanceName()
	ba.lock.RLock()
	supported, ok := ba.zstdSupport[instanceName]
	ba.lock.RUnlock()
	if ok {
		return supported, nil
	}

	serverCapabilities, err := ba.getValidServerCapabilities(ctx, instanceName)
	if err != nil {
		return false, err
	}
	return supportsZSTD(serverCapabilities.CacheCapabilities), nil
}

func supportsZSTD(cacheCapabilities *remoteexecution.CacheCapabilities) bool {
	return slices.Contains(cacheCapabilities.SupportedCompressors, remoteexecution.Compressor_ZSTD)
}

func (ba *csBlobAccess) setZSTDSupport(instanceName digest.InstanceName, supported bool) {
	ba.lock.Lock()
	defer ba.lock.Unlock()

	if _, ok := ba.zstdSupport[instanceName]; !ok {
		if len(ba.zstdSupport) >= maximumCachedInstanceNames {
			delete(ba.zstdSupport, ba.evictionSet.Peek())
			ba.evictionSet.Remove()
		}
		ba.evictionSet.Insert(instanceName)
	}
	ba.zstdSupport[instanceName] = supported
}

func (ba *csBlobAccess) Get(ctx context.Context, digest digest.Digest) (*chunk.Chunk, error) {
	useCompression, err := ba.shouldUseZSTDCompression(ctx, digest)
	if err != nil {
		return nil, err
	}

	compressor := remoteexecution.Compressor_IDENTITY
	if useCompression {
		compressor = remoteexecution.Compressor_ZSTD
	}

	digestFunction := digest.GetDigestFunction()
	req := &remoteexecution.BatchReadBlobsRequest{
		InstanceName:          digest.GetInstanceName().String(),
		Digests:               []*remoteexecution.Digest{digest.GetProto()},
		AcceptableCompressors: []remoteexecution.Compressor_Value{compressor},
		DigestFunction:        digestFunction.GetEnumValue(),
	}

	resp, err := ba.contentAddressableStorageClient.BatchReadBlobs(ctx, req)
	if err != nil {
		return nil, err
	}

	if len(resp.Responses) != 1 {
		return nil, status.Errorf(codes.Internal, "Expected 1 response, got %d", len(resp.Responses))
	}

	r := resp.Responses[0]
	if err := status.ErrorProto(r.Status); err != nil {
		return nil, err
	}

	c, err := chunk.NewChunkFromEncoded(r.Data, int(digest.GetSizeBytes()), r.Compressor)
	if err != nil {
		return nil, util.StatusWrapWithCode(err, codes.Internal, "Failed to decode upstream response")
	}

	if actualDigest := c.ComputeDigest(digestFunction); actualDigest != digest {
		return nil, status.Errorf(codes.Internal, "Digest mismatch, expected %s, got %s", digest.String(), actualDigest.String())
	}

	return c, nil
}

func (ba *csBlobAccess) Put(ctx context.Context, digest digest.Digest, value *chunk.Chunk) error {
	useCompression, err := ba.shouldUseZSTDCompression(ctx, digest)
	if err != nil {
		return err
	}

	compressor := remoteexecution.Compressor_IDENTITY
	if useCompression {
		compressor = remoteexecution.Compressor_ZSTD
	}
	data, err := value.GetEncodedBytes(compressor)
	if err != nil {
		return err
	}

	req := &remoteexecution.BatchUpdateBlobsRequest{
		InstanceName:   digest.GetInstanceName().String(),
		DigestFunction: digest.GetDigestFunction().GetEnumValue(),
		Requests: []*remoteexecution.BatchUpdateBlobsRequest_Request{
			{Digest: digest.GetProto(), Data: data, Compressor: compressor},
		},
	}

	resp, err := ba.contentAddressableStorageClient.BatchUpdateBlobs(ctx, req)
	if err != nil {
		return err
	}
	if len(resp.Responses) != 1 {
		return status.Errorf(codes.Internal, "Expected 1 response, got %d", len(resp.Responses))
	}
	r := resp.Responses[0]
	if r.GetStatus().GetCode() != int32(codes.OK) {
		return status.ErrorProto(r.Status)
	}
	return nil
}

func (ba *csBlobAccess) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	return findMissingBlobsInternal(ctx, digests, ba.contentAddressableStorageClient)
}

func findMissingBlobsInternal(ctx context.Context, digests digest.Set, cas remoteexecution.ContentAddressableStorageClient) (digest.Set, error) {
	type findMissingBatch struct {
		digestFunction digest.Function
		blobDigests    []*remoteexecution.Digest
	}

	// Partition all digests by digest function, as the
	// FindMissingBlobs() RPC can only process digests for a single
	// instance name and digest function. Partition each of the
	// resulting lists into batches as well, so that the request
	// messages stay below the maximum message size.
	perFunctionDigests := map[digest.Function][]*remoteexecution.Digest{}
	for _, digest := range digests.Items() {
		digestFunction := digest.GetDigestFunction()
		perFunctionDigests[digestFunction] = append(perFunctionDigests[digestFunction], digest.GetProto())
	}
	var batches []findMissingBatch
	for digestFunction, blobDigests := range perFunctionDigests {
		for len(blobDigests) > 0 {
			n := min(len(blobDigests), blobstore.RecommendedFindMissingDigestsCount)
			batches = append(batches, findMissingBatch{
				digestFunction: digestFunction,
				blobDigests:    blobDigests[:n],
			})
			blobDigests = blobDigests[n:]
		}
	}

	// Call FindMissingBlobs() for all batches concurrently.
	missingPerBatch := make([]digest.Set, len(batches))
	group, groupCtx := errgroup.WithContext(ctx)
	for indexIter, batchIter := range batches {
		index, batch := indexIter, batchIter
		group.Go(func() error {
			response, err := cas.FindMissingBlobs(groupCtx, &remoteexecution.FindMissingBlobsRequest{
				InstanceName:   batch.digestFunction.GetInstanceName().String(),
				BlobDigests:    batch.blobDigests,
				DigestFunction: batch.digestFunction.GetEnumValue(),
			})
			if err != nil {
				return err
			}

			// Convert results back.
			missingDigests := digest.NewSetBuilder(len(response.MissingBlobDigests))
			for _, proto := range response.MissingBlobDigests {
				blobDigest, err := batch.digestFunction.NewDigestFromProto(proto)
				if err != nil {
					return err
				}
				missingDigests.Add(blobDigest)
			}
			missingPerBatch[index] = missingDigests.Build()
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return digest.EmptySet, err
	}
	return digest.GetUnion(missingPerBatch), nil
}

// getValidServerCapabilities obtains the capabilities of the server for
// an instance name, and checks that they include the features that are
// needed to access chunks. If so, it remembers whether compression is
// supported.
func (ba *csBlobAccess) getValidServerCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	serverCapabilities, err := getServerCapabilitiesWithCacheCapabilities(ctx, ba.capabilitiesClient, instanceName)
	if err != nil {
		return nil, err
	}

	cacheCapabilities := serverCapabilities.CacheCapabilities

	if !cacheCapabilities.SplitBlobSupport {
		return nil, status.Errorf(codes.Internal, "Upstream server does not support split blob requests")
	}
	if !cacheCapabilities.SpliceBlobSupport {
		return nil, status.Errorf(codes.Internal, "Upstream server does not support splice blob requests")
	}
	if cacheCapabilities.RepMaxCdcParams == nil {
		return nil, status.Errorf(codes.Internal, "Upstream server does not support RepMaxCDC")
	}

	if ba.preferCompression {
		ba.setZSTDSupport(instanceName, supportsZSTD(cacheCapabilities))
	}
	return serverCapabilities, nil
}

func (ba *csBlobAccess) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	serverCapabilities, err := ba.getValidServerCapabilities(ctx, instanceName)
	if err != nil {
		return nil, err
	}

	// Only return fields that pertain to the Content Addressable
	// Storage. Don't set 'max_batch_total_size_bytes', as we don't
	// issue batch operations.
	cacheCapabilities := serverCapabilities.CacheCapabilities
	return &remoteexecution.ServerCapabilities{
		CacheCapabilities: &remoteexecution.CacheCapabilities{
			DigestFunctions: digest.RemoveUnsupportedDigestFunctions(cacheCapabilities.DigestFunctions),
			RepMaxCdcParams: cacheCapabilities.RepMaxCdcParams,
		},
		DeprecatedApiVersion: serverCapabilities.DeprecatedApiVersion,
		LowApiVersion:        serverCapabilities.LowApiVersion,
		HighApiVersion:       serverCapabilities.HighApiVersion,
	}, nil
}
