package grpcclients_test

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/bazelbuild/remote-apis/build/bazel/semver"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcclients"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.uber.org/mock/gomock"
)

func expectGetCapabilitiesWithZSTD(client *mock.MockClientConnInterface) {
	client.EXPECT().Invoke(
		gomock.Any(),
		"/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
		proto.Merge(reply.(proto.Message), &remoteexecution.ServerCapabilities{
			CacheCapabilities: &remoteexecution.CacheCapabilities{
				DigestFunctions: digest.SupportedDigestFunctions,
				SupportedCompressors: []remoteexecution.Compressor_Value{
					remoteexecution.Compressor_ZSTD,
				},
				SplitBlobSupport:  true,
				SpliceBlobSupport: true,
				RepMaxCdcParams: &remoteexecution.RepMaxCdcParams{
					MinChunkSizeBytes: 256 << 10,
					HorizonSizeBytes:  8 * 256 << 10,
				},
			},
		})
		return nil
	}).AnyTimes()
}

func TestCSBlobAccessPut(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	client := mock.NewMockClientConnInterface(ctrl)
	blobAccess := grpcclients.NewCSBlobAccess(client, false)

	blobDigest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)

	t.Run("InitialFailure", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).Return(status.Error(codes.Internal, "Failed to create outgoing connection"))

		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Failed to create outgoing connection"),
			blobAccess.Put(ctx, blobDigest, chunk.NewChunk([]byte("Hello"))))
	})

	t.Run("ServerFailure", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, req, reply interface{}, opts ...grpc.CallOption) error {
			resp := reply.(*remoteexecution.BatchUpdateBlobsResponse)
			resp.Responses = []*remoteexecution.BatchUpdateBlobsResponse_Response{
				{
					Digest: blobDigest.GetProto(),
					Status: status.New(codes.Unavailable, "Disk on fire").Proto(),
				},
			}
			return nil
		})

		testutil.RequireEqualStatus(t,
			status.Error(codes.Unavailable, "Disk on fire"),
			blobAccess.Put(ctx, blobDigest, chunk.NewChunk([]byte("Hello"))))
	})

	t.Run("Success", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
			testutil.EqProto(t, &remoteexecution.BatchUpdateBlobsRequest{
				InstanceName:   "hello",
				DigestFunction: remoteexecution.DigestFunction_MD5,
				Requests: []*remoteexecution.BatchUpdateBlobsRequest_Request{
					{
						Digest:     blobDigest.GetProto(),
						Data:       []byte("Hello"),
						Compressor: remoteexecution.Compressor_IDENTITY,
					},
				},
			}),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, req, reply interface{}, opts ...grpc.CallOption) error {
			resp := reply.(*remoteexecution.BatchUpdateBlobsResponse)
			resp.Responses = []*remoteexecution.BatchUpdateBlobsResponse_Response{
				{
					Digest: blobDigest.GetProto(),
					Status: status.New(codes.OK, "").Proto(),
				},
			}
			return nil
		})

		err := blobAccess.Put(ctx, blobDigest, chunk.NewChunk([]byte("Hello")))
		require.NoError(t, err)
	})
}

func TestCSBlobAccessGet(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	client := mock.NewMockClientConnInterface(ctrl)
	blobAccess := grpcclients.NewCSBlobAccess(client, false)

	blobDigest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)

	t.Run("Success", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
			testutil.EqProto(t, &remoteexecution.BatchReadBlobsRequest{
				InstanceName:          "hello",
				Digests:               []*remoteexecution.Digest{blobDigest.GetProto()},
				AcceptableCompressors: []remoteexecution.Compressor_Value{remoteexecution.Compressor_IDENTITY},
				DigestFunction:        remoteexecution.DigestFunction_MD5,
			}),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, req, reply interface{}, opts ...grpc.CallOption) error {
			resp := reply.(*remoteexecution.BatchReadBlobsResponse)
			resp.Responses = []*remoteexecution.BatchReadBlobsResponse_Response{
				{
					Digest:     blobDigest.GetProto(),
					Data:       []byte("Hello"),
					Status:     status.New(codes.OK, "").Proto(),
					Compressor: remoteexecution.Compressor_IDENTITY,
				},
			}
			return nil
		})

		chunk, err := blobAccess.Get(ctx, blobDigest)
		require.NoError(t, err)
		data := chunk.GetBytes()
		require.Equal(t, []byte("Hello"), data)
	})

	t.Run("InitialFailure", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).Return(status.Error(codes.Internal, "Failed to create outgoing connection"))

		_, err := blobAccess.Get(ctx, blobDigest)
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Failed to create outgoing connection"),
			err)
	})

	t.Run("ServerFailure", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, req, reply interface{}, opts ...grpc.CallOption) error {
			resp := reply.(*remoteexecution.BatchReadBlobsResponse)
			resp.Responses = []*remoteexecution.BatchReadBlobsResponse_Response{
				{
					Digest: blobDigest.GetProto(),
					Status: status.New(codes.Internal, "Lost connection to server").Proto(),
				},
			}
			return nil
		})

		_, err := blobAccess.Get(ctx, blobDigest)
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Lost connection to server"),
			err)
	})
}

func TestCSBlobAccessGetCapabilities(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	client := mock.NewMockClientConnInterface(ctrl)
	blobAccess := grpcclients.NewCSBlobAccess(client, false)

	t.Run("BackendFailure", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
			testutil.EqProto(t, &remoteexecution.GetCapabilitiesRequest{
				InstanceName: "hello/world",
			}),
			gomock.Any(),
			gomock.Any(),
		).Return(status.Error(codes.Unavailable, "Server offline"))

		_, err := blobAccess.GetCapabilities(ctx, util.Must(digest.NewInstanceName("hello/world")))
		testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Server offline"), err)
	})

	t.Run("OnlyExecution", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
			testutil.EqProto(t, &remoteexecution.GetCapabilitiesRequest{
				InstanceName: "hello/world",
			}),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
			proto.Merge(reply.(proto.Message), &remoteexecution.ServerCapabilities{
				ExecutionCapabilities: &remoteexecution.ExecutionCapabilities{
					DigestFunction:  remoteexecution.DigestFunction_SHA256,
					DigestFunctions: digest.SupportedDigestFunctions,
					ExecEnabled:     true,
				},
				DeprecatedApiVersion: &semver.SemVer{Major: 2},
				LowApiVersion:        &semver.SemVer{Major: 2},
				HighApiVersion:       &semver.SemVer{Major: 2},
			})
			return nil
		})

		_, err := blobAccess.GetCapabilities(ctx, util.Must(digest.NewInstanceName("hello/world")))
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Instance name \"hello/world\" does not support remote caching"), err)
	})

	t.Run("Success", func(t *testing.T) {
		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
			testutil.EqProto(t, &remoteexecution.GetCapabilitiesRequest{
				InstanceName: "hello/world",
			}),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
			proto.Merge(reply.(proto.Message), &remoteexecution.ServerCapabilities{
				CacheCapabilities: &remoteexecution.CacheCapabilities{
					DigestFunctions: []remoteexecution.DigestFunction_Value{
						remoteexecution.DigestFunction_SHA256,
						remoteexecution.DigestFunction_VSO,
					},
					ActionCacheUpdateCapabilities: &remoteexecution.ActionCacheUpdateCapabilities{
						UpdateEnabled: true,
					},
					MaxBatchTotalSizeBytes:      1 << 20,
					SymlinkAbsolutePathStrategy: remoteexecution.SymlinkAbsolutePathStrategy_ALLOWED,
					SupportedCompressors: []remoteexecution.Compressor_Value{
						remoteexecution.Compressor_ZSTD,
					},
					SplitBlobSupport:  true,
					SpliceBlobSupport: true,
					RepMaxCdcParams: &remoteexecution.RepMaxCdcParams{
						MinChunkSizeBytes: 256 << 10,
						HorizonSizeBytes:  8 * 256 << 10,
					},
				},
				ExecutionCapabilities: &remoteexecution.ExecutionCapabilities{
					DigestFunction:  remoteexecution.DigestFunction_SHA256,
					DigestFunctions: digest.SupportedDigestFunctions,
					ExecEnabled:     true,
				},
				DeprecatedApiVersion: &semver.SemVer{Major: 2},
				LowApiVersion:        &semver.SemVer{Major: 2},
				HighApiVersion:       &semver.SemVer{Major: 2},
			})
			return nil
		})

		serverCapabilities, err := blobAccess.GetCapabilities(ctx, util.Must(digest.NewInstanceName("hello/world")))
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &remoteexecution.ServerCapabilities{
			CacheCapabilities: &remoteexecution.CacheCapabilities{
				DigestFunctions: []remoteexecution.DigestFunction_Value{
					remoteexecution.DigestFunction_SHA256,
				},
				RepMaxCdcParams: &remoteexecution.RepMaxCdcParams{
					MinChunkSizeBytes: 256 << 10,
					HorizonSizeBytes:  8 * 256 << 10,
				},
			},
			DeprecatedApiVersion: &semver.SemVer{Major: 2},
			LowApiVersion:        &semver.SemVer{Major: 2},
			HighApiVersion:       &semver.SemVer{Major: 2},
		}, serverCapabilities)
	})
}

func TestCSBlobAccessPutWithCompression(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	client := mock.NewMockClientConnInterface(ctrl)
	blobAccess := grpcclients.NewCSBlobAccess(client, true)

	expectGetCapabilitiesWithZSTD(client)
	blobDigest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "1411ffd5854fa029dc4d231aa89311eb", 1000)

	t.Run("SuccessWithCompression", func(t *testing.T) {
		largeData := make([]byte, 1000)
		for i := range largeData {
			largeData[i] = byte('A' + (i % 26))
		}

		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, req, reply interface{}, opts ...grpc.CallOption) error {
			r := req.(*remoteexecution.BatchUpdateBlobsRequest)
			require.Len(t, r.Requests, 1)
			require.Equal(t, remoteexecution.Compressor_ZSTD, r.Requests[0].Compressor)
			require.Less(t, len(r.Requests[0].Data), 1000, "Compressed data should be smaller than original")

			resp := reply.(*remoteexecution.BatchUpdateBlobsResponse)
			resp.Responses = []*remoteexecution.BatchUpdateBlobsResponse_Response{
				{
					Digest: blobDigest.GetProto(),
					Status: status.New(codes.OK, "").Proto(),
				},
			}
			return nil
		})

		err := blobAccess.Put(ctx, blobDigest, chunk.NewChunk(largeData))
		require.NoError(t, err)
	})
}

func TestCSBlobAccessGetWithCompression(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	client := mock.NewMockClientConnInterface(ctrl)
	blobAccess := grpcclients.NewCSBlobAccess(client, true)

	expectGetCapabilitiesWithZSTD(client)

	t.Run("SuccessWithCompression", func(t *testing.T) {
		expectedData := make([]byte, 1000)
		for i := range expectedData {
			expectedData[i] = byte('A' + (i % 26))
		}
		largeDigest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "1411ffd5854fa029dc4d231aa89311eb", 1000)

		encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
		require.NoError(t, err)
		compressedData := encoder.EncodeAll(expectedData, nil)

		client.EXPECT().Invoke(
			ctx,
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
			testutil.EqProto(t, &remoteexecution.BatchReadBlobsRequest{
				InstanceName:          "hello",
				Digests:               []*remoteexecution.Digest{largeDigest.GetProto()},
				AcceptableCompressors: []remoteexecution.Compressor_Value{remoteexecution.Compressor_ZSTD},
				DigestFunction:        remoteexecution.DigestFunction_MD5,
			}),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, req, reply interface{}, opts ...grpc.CallOption) error {
			resp := reply.(*remoteexecution.BatchReadBlobsResponse)
			resp.Responses = []*remoteexecution.BatchReadBlobsResponse_Response{
				{
					Digest:     largeDigest.GetProto(),
					Data:       compressedData,
					Status:     status.New(codes.OK, "").Proto(),
					Compressor: remoteexecution.Compressor_ZSTD,
				},
			}
			return nil
		})

		chunk, err := blobAccess.Get(ctx, largeDigest)
		require.NoError(t, err)
		data := chunk.GetBytes()
		require.Equal(t, expectedData, data)
	})
}

func TestCSBlobAccessFindMissing(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	client := mock.NewMockClientConnInterface(ctrl)
	blobAccess := grpcclients.NewCSBlobAccess(client, false)

	digest1 := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)
	digest2 := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "1411ffd5854fa029dc4d231aa89311eb", 1000)

	t.Run("Success", func(t *testing.T) {
		client.EXPECT().Invoke(
			gomock.Any(),
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, req, reply interface{}, opts ...grpc.CallOption) error {
			r := req.(*remoteexecution.FindMissingBlobsRequest)
			require.Equal(t, "hello", r.InstanceName)
			require.Len(t, r.BlobDigests, 2)
			resp := reply.(*remoteexecution.FindMissingBlobsResponse)
			resp.MissingBlobDigests = []*remoteexecution.Digest{digest2.GetProto()}
			return nil
		})

		digestsToSearch := digest.NewSetBuilder(0).Add(digest1).Add(digest2).Build()
		missing, err := blobAccess.FindMissing(ctx, digestsToSearch)
		require.NoError(t, err)
		require.Equal(t, digest.NewSetBuilder(0).Add(digest2).Build(), missing)
	})

	// Requests with more digests than fit in a single message are
	// split into multiple concurrent calls.
	t.Run("MultipleBatches", func(t *testing.T) {
		digestCount := blobstore.RecommendedFindMissingDigestsCount + 1
		digestsToSearch := digest.NewSetBuilder(digestCount)
		for i := 0; i < digestCount; i++ {
			digestsToSearch.Add(digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, fmt.Sprintf("%032x", i), 1))
		}

		var lock sync.Mutex
		batchSizes := []int{}
		client.EXPECT().Invoke(
			gomock.Any(),
			"/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, method string, req, reply interface{}, opts ...grpc.CallOption) error {
			r := req.(*remoteexecution.FindMissingBlobsRequest)
			require.Equal(t, "hello", r.InstanceName)
			lock.Lock()
			batchSizes = append(batchSizes, len(r.BlobDigests))
			lock.Unlock()
			resp := reply.(*remoteexecution.FindMissingBlobsResponse)
			resp.MissingBlobDigests = r.BlobDigests
			return nil
		}).Times(2)

		missing, err := blobAccess.FindMissing(ctx, digestsToSearch.Build())
		require.NoError(t, err)
		require.Equal(t, digestsToSearch.Build(), missing)
		require.ElementsMatch(t, []int{blobstore.RecommendedFindMissingDigestsCount, 1}, batchSizes)
	})
}

// expectGetCapabilitiesPerInstance installs an AnyTimes GetCapabilities
// mock that dispatches on the request's instance name, returning the
// compressors given by compressorsByInstance. The returned int pointer
// counts how many GetCapabilities calls were made, so tests can assert
// that caching avoids redundant negotiations.
func expectGetCapabilitiesPerInstance(client *mock.MockClientConnInterface, compressorsByInstance map[string][]remoteexecution.Compressor_Value) *int {
	count := 0
	client.EXPECT().Invoke(
		gomock.Any(),
		"/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
		count++
		req := args.(*remoteexecution.GetCapabilitiesRequest)
		proto.Merge(reply.(proto.Message), &remoteexecution.ServerCapabilities{
			CacheCapabilities: &remoteexecution.CacheCapabilities{
				DigestFunctions:      digest.SupportedDigestFunctions,
				SupportedCompressors: compressorsByInstance[req.InstanceName],
				SplitBlobSupport:     true,
				SpliceBlobSupport:    true,
				RepMaxCdcParams: &remoteexecution.RepMaxCdcParams{
					MinChunkSizeBytes: 256 << 10,
					HorizonSizeBytes:  8 * 256 << 10,
				},
			},
		})
		return nil
	}).AnyTimes()
	return &count
}

// expectBatchReadBlobsRecordingCompressor installs an AnyTimes
// BatchReadBlobs mock that records the requested compressor for each
// call, and replies with IDENTITY-compressed data whose digest matches.
func expectBatchReadBlobsRecordingCompressor(client *mock.MockClientConnInterface) *[]remoteexecution.Compressor_Value {
	requested := []remoteexecution.Compressor_Value{}
	client.EXPECT().Invoke(
		gomock.Any(),
		"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
		req := args.(*remoteexecution.BatchReadBlobsRequest)
		compressor := remoteexecution.Compressor_IDENTITY
		if len(req.AcceptableCompressors) > 0 {
			compressor = req.AcceptableCompressors[0]
		}
		requested = append(requested, compressor)
		resp := reply.(*remoteexecution.BatchReadBlobsResponse)
		resp.Responses = []*remoteexecution.BatchReadBlobsResponse_Response{
			{
				Digest:     req.Digests[0],
				Data:       []byte("Hello"),
				Status:     status.New(codes.OK, "").Proto(),
				Compressor: remoteexecution.Compressor_IDENTITY,
			},
		}
		return nil
	}).AnyTimes()
	return &requested
}

// expectBatchUpdateBlobsRecordingCompressor installs an AnyTimes
// BatchUpdateBlobs mock that records the requested compressor for each
// call and replies with success.
func expectBatchUpdateBlobsRecordingCompressor(client *mock.MockClientConnInterface) *[]remoteexecution.Compressor_Value {
	requested := []remoteexecution.Compressor_Value{}
	client.EXPECT().Invoke(
		gomock.Any(),
		"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
		req := args.(*remoteexecution.BatchUpdateBlobsRequest)
		compressor := remoteexecution.Compressor_IDENTITY
		if len(req.Requests) > 0 {
			compressor = req.Requests[0].Compressor
		}
		requested = append(requested, compressor)
		resp := reply.(*remoteexecution.BatchUpdateBlobsResponse)
		resp.Responses = []*remoteexecution.BatchUpdateBlobsResponse_Response{
			{
				Digest: req.Requests[0].Digest,
				Status: status.New(codes.OK, "").Proto(),
			},
		}
		return nil
	}).AnyTimes()
	return &requested
}

// TestCSBlobAccessCompressionPerInstanceName verifies that compressor
// negotiation is cached per instance name, so capabilities negotiated
// for one instance name never leak to another.
func TestCSBlobAccessCompressionPerInstanceName(t *testing.T) {
	// MD5("Hello"). Both instances reference the same blob bytes; only
	// the instance name differs.
	const hash = "8b1a9953c4611296a827abf8c47804d7"

	t.Run("GetZSTDInstanceThenGetUncompressedInstance", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		client := mock.NewMockClientConnInterface(ctrl)
		blobAccess := grpcclients.NewCSBlobAccess(client, true)

		capsCount := expectGetCapabilitiesPerInstance(client, map[string][]remoteexecution.Compressor_Value{
			"a": {remoteexecution.Compressor_ZSTD},
			"b": {},
		})
		requested := expectBatchReadBlobsRecordingCompressor(client)

		digestA := digest.MustNewDigest("a", remoteexecution.DigestFunction_MD5, hash, 5)
		digestB := digest.MustNewDigest("b", remoteexecution.DigestFunction_MD5, hash, 5)

		_, err := blobAccess.Get(ctx, digestA)
		require.NoError(t, err)
		_, err = blobAccess.Get(ctx, digestB)
		require.NoError(t, err)

		require.Equal(t, []remoteexecution.Compressor_Value{
			remoteexecution.Compressor_ZSTD,
			remoteexecution.Compressor_IDENTITY,
		}, *requested)
		require.Equal(t, 2, *capsCount, "each instance name must be negotiated independently")
	})

	t.Run("GetUncompressedInstanceThenGetZSTDInstance", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		client := mock.NewMockClientConnInterface(ctrl)
		blobAccess := grpcclients.NewCSBlobAccess(client, true)

		capsCount := expectGetCapabilitiesPerInstance(client, map[string][]remoteexecution.Compressor_Value{
			"a": {remoteexecution.Compressor_ZSTD},
			"b": {},
		})
		requested := expectBatchReadBlobsRecordingCompressor(client)

		digestA := digest.MustNewDigest("a", remoteexecution.DigestFunction_MD5, hash, 5)
		digestB := digest.MustNewDigest("b", remoteexecution.DigestFunction_MD5, hash, 5)

		_, err := blobAccess.Get(ctx, digestB)
		require.NoError(t, err)
		_, err = blobAccess.Get(ctx, digestA)
		require.NoError(t, err)

		// Instance "a" must still use ZSTD even though "b" was
		// negotiated first. Previously, the global cache slot was
		// poisoned with "b"'s empty list, permanently disabling
		// compression for "a".
		require.Equal(t, []remoteexecution.Compressor_Value{
			remoteexecution.Compressor_IDENTITY,
			remoteexecution.Compressor_ZSTD,
		}, *requested)
		require.Equal(t, 2, *capsCount, "each instance name must be negotiated independently")
	})

	t.Run("ClientCapabilitiesRPCForOtherDoesNotPoisonMain", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		client := mock.NewMockClientConnInterface(ctrl)
		blobAccess := grpcclients.NewCSBlobAccess(client, true)

		capsCount := expectGetCapabilitiesPerInstance(client, map[string][]remoteexecution.Compressor_Value{
			"other": {remoteexecution.Compressor_ZSTD},
			"main":  {},
		})
		requested := expectBatchReadBlobsRecordingCompressor(client)

		// A client-initiated Capabilities RPC for "other" caches its
		// ZSTD-supporting capabilities.
		_, err := blobAccess.GetCapabilities(ctx, util.Must(digest.NewInstanceName("other")))
		require.NoError(t, err)

		// A Get for "main" must negotiate "main"'s own capabilities and
		// not reuse "other"'s ZSTD decision.
		mainDigest := digest.MustNewDigest("main", remoteexecution.DigestFunction_MD5, hash, 5)
		_, err = blobAccess.Get(ctx, mainDigest)
		require.NoError(t, err)

		require.Equal(t, []remoteexecution.Compressor_Value{
			remoteexecution.Compressor_IDENTITY,
		}, *requested)
		require.Equal(t, 2, *capsCount, "main must be negotiated independently of other")
	})

	t.Run("RepeatedGetUsesCache", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		client := mock.NewMockClientConnInterface(ctrl)
		blobAccess := grpcclients.NewCSBlobAccess(client, true)

		capsCount := expectGetCapabilitiesPerInstance(client, map[string][]remoteexecution.Compressor_Value{
			"a": {remoteexecution.Compressor_ZSTD},
		})
		requested := expectBatchReadBlobsRecordingCompressor(client)

		digestA := digest.MustNewDigest("a", remoteexecution.DigestFunction_MD5, hash, 5)

		_, err := blobAccess.Get(ctx, digestA)
		require.NoError(t, err)
		_, err = blobAccess.Get(ctx, digestA)
		require.NoError(t, err)
		_, err = blobAccess.Get(ctx, digestA)
		require.NoError(t, err)

		// "a" was negotiated once; subsequent Gets must reuse the
		// cache rather than re-issuing GetCapabilities.
		require.Equal(t, []remoteexecution.Compressor_Value{
			remoteexecution.Compressor_ZSTD,
			remoteexecution.Compressor_ZSTD,
			remoteexecution.Compressor_ZSTD,
		}, *requested)
		require.Equal(t, 1, *capsCount, "cached capabilities must not be re-negotiated")
	})

	t.Run("ManyInstanceNames", func(t *testing.T) {
		// Instance names are chosen by clients. Only a limited
		// number of them should be remembered.
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		client := mock.NewMockClientConnInterface(ctrl)
		blobAccess := grpcclients.NewCSBlobAccess(client, true)

		capsCount := expectGetCapabilitiesPerInstance(client, nil)
		expectBatchReadBlobsRecordingCompressor(client)

		for i := range 1001 {
			_, err := blobAccess.Get(ctx, digest.MustNewDigest(strconv.Itoa(i), remoteexecution.DigestFunction_MD5, hash, 5))
			require.NoError(t, err)
		}
		require.Equal(t, 1001, *capsCount)

		// The last one is still known, but the first one isn't.
		_, err := blobAccess.Get(ctx, digest.MustNewDigest("1000", remoteexecution.DigestFunction_MD5, hash, 5))
		require.NoError(t, err)
		require.Equal(t, 1001, *capsCount)
		_, err = blobAccess.Get(ctx, digest.MustNewDigest("0", remoteexecution.DigestFunction_MD5, hash, 5))
		require.NoError(t, err)
		require.Equal(t, 1002, *capsCount)
	})
}

// TestCSBlobAccessPutCompressionPerInstanceName verifies the upload path
// uses the compressor negotiated for the request's own instance name,
// so an instance that does not advertise ZSTD never receives a
// BatchUpdateBlobs request with Compressor=ZSTD (a spec violation a
// conformant server is entitled to reject).
func TestCSBlobAccessPutCompressionPerInstanceName(t *testing.T) {
	const hash = "8b1a9953c4611296a827abf8c47804d7"

	t.Run("ZSTDInstanceThenUncompressedInstance", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		client := mock.NewMockClientConnInterface(ctrl)
		blobAccess := grpcclients.NewCSBlobAccess(client, true)

		capsCount := expectGetCapabilitiesPerInstance(client, map[string][]remoteexecution.Compressor_Value{
			"a": {remoteexecution.Compressor_ZSTD},
			"b": {},
		})
		requested := expectBatchUpdateBlobsRecordingCompressor(client)

		digestA := digest.MustNewDigest("a", remoteexecution.DigestFunction_MD5, hash, 5)
		digestB := digest.MustNewDigest("b", remoteexecution.DigestFunction_MD5, hash, 5)

		require.NoError(t, blobAccess.Put(ctx, digestA, chunk.NewChunk([]byte("Hello"))))
		require.NoError(t, blobAccess.Put(ctx, digestB, chunk.NewChunk([]byte("Hello"))))

		require.Equal(t, []remoteexecution.Compressor_Value{
			remoteexecution.Compressor_ZSTD,
			remoteexecution.Compressor_IDENTITY,
		}, *requested)
		require.Equal(t, 2, *capsCount)
	})

	t.Run("UncompressedInstanceThenZSTDInstance", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		client := mock.NewMockClientConnInterface(ctrl)
		blobAccess := grpcclients.NewCSBlobAccess(client, true)

		capsCount := expectGetCapabilitiesPerInstance(client, map[string][]remoteexecution.Compressor_Value{
			"a": {remoteexecution.Compressor_ZSTD},
			"b": {},
		})
		requested := expectBatchUpdateBlobsRecordingCompressor(client)

		digestA := digest.MustNewDigest("a", remoteexecution.DigestFunction_MD5, hash, 5)
		digestB := digest.MustNewDigest("b", remoteexecution.DigestFunction_MD5, hash, 5)

		require.NoError(t, blobAccess.Put(ctx, digestB, chunk.NewChunk([]byte("Hello"))))
		require.NoError(t, blobAccess.Put(ctx, digestA, chunk.NewChunk([]byte("Hello"))))

		require.Equal(t, []remoteexecution.Compressor_Value{
			remoteexecution.Compressor_IDENTITY,
			remoteexecution.Compressor_ZSTD,
		}, *requested)
		require.Equal(t, 2, *capsCount)
	})
}

// TestCSBlobAccessCompressionRejectedCapabilitiesNotCached verifies that
// a GetCapabilities response that fails validation does not seed the
// compressor cache. The rejected response's compressors must not leak
// to subsequent operations for the same instance name.
func TestCSBlobAccessCompressionRejectedCapabilitiesNotCached(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	client := mock.NewMockClientConnInterface(ctrl)
	blobAccess := grpcclients.NewCSBlobAccess(client, true)

	instanceName := util.Must(digest.NewInstanceName("a"))
	blobDigest := digest.MustNewDigest("a", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)

	// First GetCapabilities: advertises ZSTD but lacks SplitBlobSupport,
	// so the response is rejected with an Internal error.
	first := client.EXPECT().Invoke(
		ctx,
		"/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
		proto.Merge(reply.(proto.Message), &remoteexecution.ServerCapabilities{
			CacheCapabilities: &remoteexecution.CacheCapabilities{
				SupportedCompressors: []remoteexecution.Compressor_Value{remoteexecution.Compressor_ZSTD},
			},
		})
		return nil
	}).Times(1)

	// Second GetCapabilities: a valid response. If the rejected first
	// response had poisoned the cache, this second negotiation would not
	// be issued at all (the cache would already be populated).
	second := client.EXPECT().Invoke(
		ctx,
		"/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
		proto.Merge(reply.(proto.Message), &remoteexecution.ServerCapabilities{
			CacheCapabilities: &remoteexecution.CacheCapabilities{
				DigestFunctions:      digest.SupportedDigestFunctions,
				SupportedCompressors: []remoteexecution.Compressor_Value{remoteexecution.Compressor_ZSTD},
				SplitBlobSupport:     true,
				SpliceBlobSupport:    true,
				RepMaxCdcParams: &remoteexecution.RepMaxCdcParams{
					MinChunkSizeBytes: 256 << 10,
					HorizonSizeBytes:  8 * 256 << 10,
				},
			},
		})
		return nil
	}).Times(1)

	gomock.InOrder(first, second)

	// The rejected GetCapabilities must surface an error.
	_, err := blobAccess.GetCapabilities(ctx, instanceName)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Upstream server does not support split blob requests"), err)

	// The Get must re-negotiate (cache not poisoned) and, once valid
	// capabilities are cached, request ZSTD.
	client.EXPECT().Invoke(
		ctx,
		"/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
		testutil.EqProto(t, &remoteexecution.BatchReadBlobsRequest{
			InstanceName:          "a",
			Digests:               []*remoteexecution.Digest{blobDigest.GetProto()},
			AcceptableCompressors: []remoteexecution.Compressor_Value{remoteexecution.Compressor_ZSTD},
			DigestFunction:        remoteexecution.DigestFunction_MD5,
		}),
		gomock.Any(),
		gomock.Any(),
	).DoAndReturn(func(ctx context.Context, method string, args, reply interface{}, opts ...grpc.CallOption) error {
		resp := reply.(*remoteexecution.BatchReadBlobsResponse)
		resp.Responses = []*remoteexecution.BatchReadBlobsResponse_Response{
			{
				Digest:     blobDigest.GetProto(),
				Data:       []byte("Hello"),
				Status:     status.New(codes.OK, "").Proto(),
				Compressor: remoteexecution.Compressor_IDENTITY,
			},
		}
		return nil
	})

	_, err = blobAccess.Get(ctx, blobDigest)
	require.NoError(t, err)
}
