package cas_test

import (
	"context"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

// TestNestedBlobReplicatorReplicateSinkErrorPropagation verifies that
// errors returned by the sink write of the dequeued blob itself are not
// discarded. The worker loop in Replicate must surface a failure of the
// parent Action/Directory/Tree blob's own replication, even when the
// expander (which reads the blob from the source CAS) succeeds.
func TestNestedBlobReplicatorReplicateSinkErrorPropagation(t *testing.T) {
	for _, test := range []struct {
		description string
		// Whether the source read (expander) fails in addition to
		// the top-level sink write.
		expanderFailure bool
		// Whether the Directory has a child file that the expander
		// replicates directly to the sink.
		hasChildFile bool
	}{
		{
			description: "Sink write of dequeued blob fails, expander succeeds",
		},
		{
			description:  "Sink write of dequeued blob fails, child file replicated",
			hasChildFile: true,
		},
		{
			description:     "Sink write and expander both fail",
			expanderFailure: true,
		},
	} {
		t.Run(test.description, func(t *testing.T) {
			ctrl, ctx := gomock.WithContext(context.Background(), t)
			replicator := mock.NewMockReplicator(ctrl)
			directoryReader := mock.NewMockReader[*remoteexecution.Directory](ctrl)
			nestedReplicator := cas.NewNestedBlobReplicator(
				replicator,
				10000,
				mock.NewMockReader[*remoteexecution.Action](ctrl),
				directoryReader,
				mock.NewMockStreamReader(ctrl),
				digest.KeyWithoutInstance,
			)

			directoryDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_MD5, "006a8fcea3babf8b029e14faba3553f4", 2)
			fileDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_MD5, "6f881c3ef7c841fa5fe3f9e35fd8a745", 7)

			directory := &remoteexecution.Directory{}
			if test.hasChildFile {
				directory.Files = []*remoteexecution.FileNode{
					{
						Name: "file",
						Digest: &remoteexecution.Digest{
							Hash:      "6f881c3ef7c841fa5fe3f9e35fd8a745",
							SizeBytes: 7,
						},
					},
				}
			}

			nestedReplicator.EnqueueDirectory(directoryDigest)

			// Empty file sets are always replicated by the expander.
			replicator.EXPECT().Replicate(ctx, digest.EmptySet).AnyTimes()

			// The sink write of the dequeued blob itself fails.
			replicator.EXPECT().Replicate(ctx, directoryDigest.ToSingletonSet()).
				Return(status.Error(codes.Internal, "sink failure"))

			// The expander reads the Directory from the source CAS.
			if test.expanderFailure {
				directoryReader.EXPECT().Read(ctx, directoryDigest).
					Return(nil, status.Error(codes.NotFound, "source missing"))
			} else {
				directoryReader.EXPECT().Read(ctx, directoryDigest).Return(directory, nil)
			}

			if test.hasChildFile {
				replicator.EXPECT().Replicate(ctx, digest.NewSetBuilder(1).Add(fileDigest).Build()).Return(nil)
			}

			err := nestedReplicator.Replicate(ctx)
			require.Error(t, err)

			if !test.expanderFailure {
				// The sink write failed and the expander succeeded:
				// the sink error must propagate.
				require.Equal(t, codes.Internal, status.Code(err))
				testutil.RequirePrefixedStatus(t, status.Error(codes.Internal, "Failed to replicate blob"), err)
				require.Contains(t, status.Convert(err).Message(), "sink failure")
			} else {
				// When both fail, the expander error takes precedence
				// (it is checked first), but no error is swallowed.
				require.Equal(t, codes.NotFound, status.Code(err))
				testutil.RequirePrefixedStatus(t, status.Error(codes.NotFound, "Failed to replicate nested object"), err)
				require.Contains(t, status.Convert(err).Message(), "source missing")
			}
		})
	}
}
