package cas_test

import (
	"archive/zip"
	"bytes"
	"context"
	"io"
	"math/rand"
	"sync"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunkmappingvalidating"
	"github.com/buildbarn/bb-storage/pkg/blobstore/coder"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"
)

// staticCapabilitiesProvider returns a fixed set of capabilities from
// the supplied RepMaxCdcParams. It is used in tests so the CS can
// advertise its chunking parameters to the CDCParametersFetcher.
type staticCapabilitiesProvider struct {
	params *remoteexecution.RepMaxCdcParams
}

func (p staticCapabilitiesProvider) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	return &remoteexecution.ServerCapabilities{
		CacheCapabilities: &remoteexecution.CacheCapabilities{
			RepMaxCdcParams: p.params,
		},
	}, nil
}

// readWriterAtBuffer adapts a bytes.Buffer to the
// blobstore.ReadWriterAt interface required by ZIPWritingBlobAccess.
// It is backed by a single byte slice that grows as needed.
// ZIPWritingBlobAccess releases its own lock around the calls to
// ReadWriterAt (e.g., during PutReader's parallel chunk writes), so
// this implementation must be safe for concurrent use.
type readWriterAtBuffer struct {
	mu   sync.Mutex
	data []byte
}

func (b *readWriterAtBuffer) ReadAt(p []byte, off int64) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if off >= int64(len(b.data)) {
		return 0, io.EOF
	}
	n := copy(p, b.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (b *readWriterAtBuffer) WriteAt(p []byte, off int64) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if off+int64(len(p)) > int64(len(b.data)) {
		newSize := off + int64(len(p))
		if newSize > int64(cap(b.data)) {
			newCap := newSize
			if newCap < 2*int64(cap(b.data)) {
				newCap = 2 * int64(cap(b.data))
			}
			nd := make([]byte, newSize, newCap)
			copy(nd, b.data)
			b.data = nd
		} else {
			b.data = b.data[:newSize]
		}
	}
	copy(b.data[off:], p)
	return len(p), nil
}

// TestReplicatorZIPBackupRestoreRoundTrip reproduces the documented
// bb_copy ZIP backup/restore use case (cmd/bb_copy/main.go header
// comment: "this tool can also be used to backup and restore parts of
// the Content Addressable Storage"), and corresponds to Procedure 2 in
// the test plan.
//
// It builds a source CAS backed by a ZIPWritingBlobAccess (an in-memory
// bytes.Buffer acting as the raw ZIP file) with CDC params
// {Min:4096, Horizon:32768}. A blob is stored under the source's
// parameters. The ZIP file is then opened with the standard
// archive/zip reader, and a fresh sink CAS is built with CDC params
// {Min:64, Horizon:32768}, with the sink CMS wrapped in
// chunkmappingvalidating (the production-standard topology).
//
// The replicator copies the blob from the ZIP source to the local
// sink. The test asserts that the sink can read the replicated blob
// back at both full-read and random-access offsets, even though the
// source's chunk mapping was created under different CDC parameters.
//
// Before the fix, this test would have failed with `NotFound` on the
// sink read, because the ZIP source's mapping arrived prevalidated
// (binary-coded CMS always decode as prevalidated) and the validating
// sink would short-circuit it, leaving the sink with chunk digests that
// were never stored as plain chunks in the sink's Chunk Storage.
func TestReplicatorZIPBackupRestoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 4096, HorizonSizeBytes: 32768}
	sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 64, HorizonSizeBytes: 32768}

	// --- Source side: ZIP-backed CAS -----------------------------------
	// The source's CS and CMS are stored in separate ZIP files, as
	// they are in the production bb_copy topology (each is an
	// independently configured blobstore backend).
	var sourceCSBuf readWriterAtBuffer
	var sourceCMSBuf readWriterAtBuffer
	sourceCS := blobstore.NewZIPWritingBlobAccess[*chunk.Chunk](
		staticCapabilitiesProvider{params: sourceParams},
		coder.NewChunkCoder(),
		digest.KeyWithoutInstance,
		&sourceCSBuf,
	)
	sourceCMSUnderlying := blobstore.NewZIPWritingBlobAccess[chunk.Mapping](
		staticCapabilitiesProvider{params: sourceParams},
		coder.NewChunkMappingCoder( /* prevalidated = */ true),
		digest.KeyWithoutInstance,
		&sourceCMSBuf,
	)
	// The source CMS is not wrapped in chunkmappingvalidating, as
	// the source is a backup file the user controls: the data has
	// already been validated at the time of the backup.
	sourceReaderPutter := cas.NewReaderPutter(sourceCS, sourceCMSUnderlying)

	// --- Sink side: in-memory local CAS with the validating CMS -------
	sinkCS := newMemoryChunkStorage()
	sinkCMSUnderlying := newMemoryCMS()
	sinkChunkBytesReader := cas.NewChunkBytesReader(sinkCS)
	sinkCDCFetcher := staticCDCParams{params: sinkParams}
	sinkCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(
		sinkCMSUnderlying,
		sinkCS,
		sinkCDCFetcher,
		sinkChunkBytesReader,
		cas.NewReaderPutter(sinkCS, sinkCMSUnderlying),
	)
	sinkReaderPutter := cas.NewReaderPutter(sinkCS, sinkCMS)

	// --- Seed the source with a 100 KiB blob ----------------------------
	data := make([]byte, 100000)
	rand.New(rand.NewSource(123)).Read(data)
	fn := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
	gen := fn.NewGenerator(int64(len(data)))
	_, err := gen.Write(data)
	require.NoError(t, err)
	blobDigest := gen.Sum()

	require.NoError(t, sourceReaderPutter.PutReader(ctx, blobDigest, bytes.NewReader(data), sourceParams),
		"Failed to seed the ZIP source CAS")

	// Finalize both ZIP files so they can be opened by archive/zip.
	require.NoError(t, sourceCS.Finalize(), "Failed to finalize source CS ZIP archive")
	require.NoError(t, sourceCMSUnderlying.Finalize(), "Failed to finalize source CMS ZIP archive")

	// --- Read back via the ZIP reading blob access ---------------------
	// Simulate a backup-then-restore cycle: re-open the bytes the
	// source ZIP writer produced as immutable ZIP files, and read
	// the CS and CMS via ZIPReadingBlobAccess.
	csZipReader, err := zip.NewReader(bytes.NewReader(sourceCSBuf.data), int64(len(sourceCSBuf.data)))
	require.NoError(t, err)
	cmsZipReader, err := zip.NewReader(bytes.NewReader(sourceCMSBuf.data), int64(len(sourceCMSBuf.data)))
	require.NoError(t, err)

	restoredSourceCS := blobstore.NewZIPReadingBlobAccess[*chunk.Chunk](
		staticCapabilitiesProvider{params: sourceParams},
		coder.NewChunkCoder(),
		digest.KeyWithoutInstance,
		csZipReader.File,
	)
	restoredSourceCMS := blobstore.NewZIPReadingBlobAccess[chunk.Mapping](
		staticCapabilitiesProvider{params: sourceParams},
		coder.NewChunkMappingCoder( /* prevalidated = */ true),
		digest.KeyWithoutInstance,
		cmsZipReader.File,
	)
	restoredSourceFetcher := blobstore.NewBlobAccessMappingFetcher(restoredSourceCMS)
	restoredSourceChunkBytesReader := cas.NewChunkBytesReader(restoredSourceCS)

	// --- Replicate from the restored ZIP source to the local sink ----
	replicator := cas.NewReplicator(
		sinkReaderPutter,
		restoredSourceChunkBytesReader,
		restoredSourceCMS,
		restoredSourceFetcher,
		staticCDCParams{params: sourceParams},
		sinkCS,
		sinkCMS,
		sinkCDCFetcher,
		digest.EmptyInstanceName,
	)
	require.NoError(t, replicator.Replicate(ctx, blobDigest.ToSingletonSet()),
		"Replicate from the ZIP source to the local sink failed")

	// --- Read back from the sink -------------------------------------
	sinkFetcher := blobstore.NewBlobAccessMappingFetcher(sinkCMS)
	reader, err := cas.GetReader(ctx, sinkChunkBytesReader, sinkFetcher, sinkParams, blobDigest, 0)
	require.NoError(t, err, "Reading the replicated blob from the sink failed")
	got, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, data, got, "Bytes read from the sink must match the source bytes")

	// Random-access read at offset 4096, exercising cas.ReadBlobAt.
	buf := make([]byte, 256)
	n, err := cas.ReadBlobAt(ctx, sinkChunkBytesReader, sinkFetcher, sinkParams, blobDigest, buf, 4096)
	require.NoError(t, err)
	require.Equal(t, 256, n)
	require.Equal(t, data[4096:4096+256], buf)

	// Confirm the validating sink CMS FindMissing reports the blob present.
	missing, err := sinkCMS.FindMissing(ctx, blobDigest.ToSingletonSet())
	require.NoError(t, err)
	require.True(t, missing.Empty(), "Validating sink CMS must report the replicated blob as present")
}
