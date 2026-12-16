package handoff_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/handoff"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// memPod is an in-memory store of one storage server. Setting down
// makes every call fail with Unavailable, as a stopped server does.
// Setting putErr makes writes fail.
type memPod struct {
	mu     sync.Mutex
	items  map[digest.Digest][]byte
	down   bool
	putErr error
	puts   int
}

func newMemPod() *memPod {
	return &memPod{items: map[digest.Digest][]byte{}}
}

func (p *memPod) setDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
}

func (p *memPod) has(d digest.Digest) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.items[d]
	return ok
}

func (p *memPod) store(d digest.Digest, value []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.items[d] = value
}

func (p *memPod) check() error {
	if p.down {
		return status.Error(codes.Unavailable, "Pod is down")
	}
	return nil
}

func (p *memPod) Get(ctx context.Context, d digest.Digest) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.check(); err != nil {
		return nil, err
	}
	if value, ok := p.items[d]; ok {
		return value, nil
	}
	return nil, status.Error(codes.NotFound, "Object not found")
}

func (p *memPod) Put(ctx context.Context, d digest.Digest, value []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.check(); err != nil {
		return err
	}
	if p.putErr != nil {
		return p.putErr
	}
	p.puts++
	p.items[d] = value
	return nil
}

func (p *memPod) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.check(); err != nil {
		return digest.EmptySet, err
	}
	missing := digest.NewSetBuilder(0)
	for _, d := range digests.Items() {
		if _, ok := p.items[d]; !ok {
			missing.Add(d)
		}
	}
	return missing.Build(), nil
}

func (*memPod) Prefetch(ctx context.Context, digests digest.Set) error { return nil }

func (*memPod) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	return &remoteexecution.ServerCapabilities{}, nil
}

// manualClock hands out timers that fire only when the test says so,
// and contexts that time out only when the test says so.
type manualClock struct {
	mu       sync.Mutex
	timers   []chan time.Time
	contexts []context.CancelFunc
}

type manualTimer struct{}

func (manualTimer) Stop() bool { return true }

func (*manualClock) Now() time.Time { return time.Unix(1000, 0) }

func (c *manualClock) NewContextWithTimeout(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	c.mu.Lock()
	c.contexts = append(c.contexts, cancel)
	c.mu.Unlock()
	return ctx, cancel
}

func (c *manualClock) NewTimer(d time.Duration) (clock.Timer, <-chan time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.timers = append(c.timers, ch)
	return manualTimer{}, ch
}

func (*manualClock) NewTicker(d time.Duration) (clock.Ticker, <-chan time.Time) {
	panic("not used")
}

func (c *manualClock) timerCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// fireTimer waits for the n-th timer (counting from 1) to exist, and
// fires it.
func (c *manualClock) fireTimer(t *testing.T, n int) {
	require.Eventually(t, func() bool { return c.timerCount() >= n }, 5*time.Second, time.Millisecond)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.timers[n-1] <- time.Unix(1000, 0)
}

func newTestDigest(name string) digest.Digest {
	h := sha256.Sum256([]byte(name))
	return digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, hex.EncodeToString(h[:]), int64(len(name)))
}

func newDigests(prefix string, n int) []digest.Digest {
	digests := make([]digest.Digest, 0, n)
	for i := 0; i < n; i++ {
		digests = append(digests, newTestDigest(prefix+string(rune('a'+i%26))+string(rune('a'+i/26))))
	}
	return digests
}

// holderSetup is one hint holder on pod "self", with peers "a" and
// "b".
type holderSetup struct {
	local  *memPod
	peers  map[string]*memPod
	clock  *manualClock
	holder *handoff.HintHolder
}

func newHolderSetup(t *testing.T, checkWithGet bool, maximumHints int) *holderSetup {
	s := &holderSetup{
		local: newMemPod(),
		peers: map[string]*memPod{"a": newMemPod(), "b": newMemPod()},
		clock: &manualClock{},
	}
	targets := map[string]blobstore.BlobAccess[[]byte]{}
	for key, pod := range s.peers {
		targets[key] = pod
	}
	s.holder = handoff.NewHintHolder(
		map[handoff_pb.StorageType]handoff.Store{
			handoff_pb.StorageType_CHUNK: handoff.NewBlobAccessStore[[]byte](s.local, targets, checkWithGet),
		},
		[]string{"a", "b"},
		s.clock,
		maximumHints,
	)
	return s
}

// run starts the holder's delivery, and returns a function that stops
// it, which returns once the drain is done.
func (s *holderSetup) run() func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.holder.Run(ctx, nil, nil)
		close(done)
	}()
	return func() {
		cancel()
		<-done
	}
}

// metricValue returns the value of a metric with the given label, or
// zero if there is none yet.
func metricValue(t *testing.T, name, labelName, labelValue string) float64 {
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == labelName && label.GetValue() == labelValue {
					if c := metric.GetCounter(); c != nil {
						return c.GetValue()
					}
					return metric.GetGauge().GetValue()
				}
			}
		}
	}
	return 0
}

func counterValue(t *testing.T, result string) float64 {
	return metricValue(t, "buildbarn_handoff_hints_total", "result", result)
}

func TestHintHolderAddHints(t *testing.T) {
	s := newHolderSetup(t, false, 3)
	digests := newDigests("add", 5)

	droppedBefore := counterValue(t, "dropped_full")
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, digests[:2]))
	// Hints already held aren't added again.
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, digests[:2]))
	require.Equal(t, uint64(2), s.holder.CountHints("a"))

	// The bound covers every target. When full, hints are dropped
	// and counted.
	require.NoError(t, s.holder.AddHints("b", handoff_pb.StorageType_CHUNK, digests[2:]))
	require.Equal(t, uint64(1), s.holder.CountHints("b"))
	require.Equal(t, droppedBefore+2, counterValue(t, "dropped_full"))

	// Stores that aren't handed off are refused.
	testutil.RequireEqualStatus(t,
		status.Error(codes.InvalidArgument, "Storage type ACTION_RESULT is not handed off by this server"),
		s.holder.AddHints("a", handoff_pb.StorageType_ACTION_RESULT, digests[:1]))
	require.Equal(t, uint64(0), s.holder.CountHints("unknown"))
}

func TestHintHolderDelivery(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	digests := newDigests("delivery", 6)
	// Items 0-3 are stored here. Item 1 is already on the target.
	// Items 4 and 5 aged out here.
	for _, d := range digests[:4] {
		s.local.store(d, []byte(d.GetHashString()))
	}
	s.peers["a"].store(digests[1], []byte("present"))

	deliveredBefore := counterValue(t, "delivered")
	skippedBefore := counterValue(t, "skipped")
	missingBefore := counterValue(t, "dropped_missing")
	stop := s.run()
	defer stop()
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, digests))
	require.Eventually(t, func() bool { return s.holder.CountHints("a") == 0 }, 5*time.Second, time.Millisecond)

	for _, d := range []digest.Digest{digests[0], digests[2], digests[3]} {
		require.True(t, s.peers["a"].has(d))
	}
	require.False(t, s.peers["a"].has(digests[4]))
	// The item the target had wasn't written again.
	require.Equal(t, 3, s.peers["a"].puts)
	require.Equal(t, deliveredBefore+3, counterValue(t, "delivered"))
	require.Equal(t, skippedBefore+1, counterValue(t, "skipped"))
	require.Equal(t, missingBefore+2, counterValue(t, "dropped_missing"))
}

func TestHintHolderWaitsForTarget(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	digests := newDigests("wait", 3)
	for _, d := range digests {
		s.local.store(d, []byte("value"))
	}
	s.peers["a"].setDown(true)

	stop := s.run()
	defer stop()
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, digests))

	// The target doesn't answer, so the holder backs off, without
	// counting failed attempts against the hints.
	require.Eventually(t, func() bool { return s.clock.timerCount() >= 1 }, 5*time.Second, time.Millisecond)
	s.clock.fireTimer(t, 1)
	s.clock.fireTimer(t, 2)
	s.clock.fireTimer(t, 3)
	require.Eventually(t, func() bool { return s.clock.timerCount() >= 4 }, 5*time.Second, time.Millisecond)
	require.Equal(t, uint64(3), s.holder.CountHints("a"))

	// Once the target answers, asking for the count makes the
	// holder try it at once, without waiting out the backoff.
	s.peers["a"].setDown(false)
	require.Eventually(t, func() bool { return s.holder.CountHints("a") == 0 }, 5*time.Second, time.Millisecond)
	for _, d := range digests {
		require.True(t, s.peers["a"].has(d))
	}
}

func TestHintHolderDropsAfterFailedDeliveries(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	d := newTestDigest("failing")
	s.local.store(d, []byte("value"))
	s.peers["a"].putErr = status.Error(codes.InvalidArgument, "Rejected")

	failedBefore := counterValue(t, "failed")
	stop := s.run()
	defer stop()
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, []digest.Digest{d}))
	// Failed deliveries are now spaced by MinimumBackoff, so that a
	// burst of transient errors doesn't exhaust the attempt budget at
	// once. Fire the backoff timers between attempts; after
	// MaximumDeliveryAttempts failed copies the hint is dropped.
	s.clock.fireTimer(t, 1)
	s.clock.fireTimer(t, 2)
	require.Eventually(t, func() bool { return s.holder.CountHints("a") == 0 }, 5*time.Second, time.Millisecond)
	// After MaximumDeliveryAttempts failed copies, the hint is dropped
	// and counted once.
	require.Equal(t, failedBefore+1, counterValue(t, "failed"))
	require.False(t, s.peers["a"].has(d))
}

func TestHintHolderActionResultsAreNotOverwritten(t *testing.T) {
	s := newHolderSetup(t, true, handoff.MaximumHints)
	present, missing := newTestDigest("ac-present"), newTestDigest("ac-missing")
	s.local.store(present, []byte("old result"))
	s.local.store(missing, []byte("result"))
	s.peers["b"].store(present, []byte("new result"))

	stop := s.run()
	defer stop()
	require.NoError(t, s.holder.AddHints("b", handoff_pb.StorageType_CHUNK, []digest.Digest{present, missing}))
	require.Eventually(t, func() bool { return s.holder.CountHints("b") == 0 }, 5*time.Second, time.Millisecond)

	value, err := s.peers["b"].Get(context.Background(), present)
	require.NoError(t, err)
	require.Equal(t, []byte("new result"), value)
	require.True(t, s.peers["b"].has(missing))
}

func TestHintHolderDrain(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	toA, toB := newDigests("drain-a", 3), newDigests("drain-b", 2)
	for _, d := range append(append([]digest.Digest{}, toA...), toB...) {
		s.local.store(d, []byte("value"))
	}
	// Hints are added while the delivery loops aren't running, as
	// in the last moments before a stop.
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, toA))
	require.NoError(t, s.holder.AddHints("b", handoff_pb.StorageType_CHUNK, toB))
	s.peers["b"].setDown(true)

	failedBefore := counterValue(t, "failed")
	s.holder.Drain()

	// Hints for the target that answers are delivered. Those for
	// targets that don't are dropped at once.
	for _, d := range toA {
		require.True(t, s.peers["a"].has(d))
	}
	require.Equal(t, uint64(0), s.holder.CountHints("a"))
	require.Equal(t, uint64(0), s.holder.CountHints("b"))
	require.Equal(t, failedBefore+2, counterValue(t, "failed"))

	// After the drain, the holder refuses new hints.
	testutil.RequireEqualStatus(t,
		status.Error(codes.Unavailable, "This server is shutting down, and no longer holds hints"),
		s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, toA))
}

func TestHintHolderDrainIsBounded(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	d := newTestDigest("slow")
	s.local.store(d, []byte("value"))

	// A target that blocks: the copy waits for the drain's context.
	blocking := &blockingPod{memPod: s.peers["a"], entered: make(chan struct{})}
	s = rebuildWithTarget(t, s, "a", blocking)
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, []digest.Digest{d}))

	done := make(chan struct{})
	go func() {
		s.holder.Drain()
		close(done)
	}()
	<-blocking.entered
	// The drain's timeout expires.
	s.clock.mu.Lock()
	cancel := s.clock.contexts[0]
	s.clock.mu.Unlock()
	cancel()
	<-done
	require.Equal(t, uint64(0), s.holder.CountHints("a"))
}

// blockingPod is a memPod whose FindMissing() blocks until the call's
// context ends.
type blockingPod struct {
	*memPod
	entered chan struct{}
	once    sync.Once
}

func (p *blockingPod) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	p.once.Do(func() { close(p.entered) })
	<-ctx.Done()
	return digest.EmptySet, util.StatusFromContext(ctx)
}

// flakyPod is a memPod whose FindMissing() fails with failErr for the
// first failCount calls, then behaves normally. It models a target
// that answers but returns a transient, non-infrastructure error such
// as DeadlineExceeded.
type flakyPod struct {
	*memPod
	mu        sync.Mutex
	failErr   error
	failCount int
	calls     int
}

func (p *flakyPod) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	p.mu.Lock()
	p.calls++
	if p.calls <= p.failCount {
		err := p.failErr
		p.mu.Unlock()
		return digest.EmptySet, err
	}
	p.mu.Unlock()
	return p.memPod.FindMissing(ctx, digests)
}

func rebuildWithTarget(t *testing.T, s *holderSetup, key string, target blobstore.BlobAccess[[]byte]) *holderSetup {
	targets := map[string]blobstore.BlobAccess[[]byte]{}
	for k, pod := range s.peers {
		targets[k] = pod
	}
	targets[key] = target
	s.holder = handoff.NewHintHolder(
		map[handoff_pb.StorageType]handoff.Store{
			handoff_pb.StorageType_CHUNK: handoff.NewBlobAccessStore[[]byte](s.local, targets, false),
		},
		[]string{"a", "b"},
		s.clock,
		handoff.MaximumHints,
	)
	return s
}

// hintGauge reads the hints gauge of a target without signalling the
// holder (CountHints would interrupt a backoff timer through t.asked),
// so a test can observe the held count while the loop waits.
func hintGauge(t *testing.T, target string) float64 {
	return metricValue(t, "buildbarn_handoff_hints", "target", target)
}

// TestHintHolderBacksOffAfterTransientError verifies that a
// non-infrastructure error from FilterMissing (such as
// DeadlineExceeded) is retried after a backoff, instead of being
// attempted back-to-back. The target fails twice and then recovers;
// the hint must survive and be delivered, with a backoff timer created
// after each failure.
func TestHintHolderBacksOffAfterTransientError(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	d := newTestDigest("transient")
	s.local.store(d, []byte("value"))
	// The target answers, but FindMissing returns a transient,
	// non-infrastructure error for the first two calls, then recovers.
	flaky := &flakyPod{
		memPod:    s.peers["a"],
		failErr:   status.Error(codes.DeadlineExceeded, "timeout"),
		failCount: 2,
	}
	s = rebuildWithTarget(t, s, "a", flaky)

	stop := s.run()
	defer stop()
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, []digest.Digest{d}))

	// The first attempt fails transiently. The holder must back off
	// (creating a timer) rather than retrying at once, and must keep
	// holding the hint.
	require.Eventually(t, func() bool { return s.clock.timerCount() >= 1 }, 5*time.Second, time.Millisecond)
	require.Equal(t, 1.0, hintGauge(t, "a"))

	// Fire the backoff; the second attempt fails the same way, so
	// another backoff timer is created and the hint is still held.
	s.clock.fireTimer(t, 1)
	require.Eventually(t, func() bool { return s.clock.timerCount() >= 2 }, 5*time.Second, time.Millisecond)
	require.Equal(t, 1.0, hintGauge(t, "a"))

	// The target has now recovered. The third attempt delivers the
	// item.
	s.clock.fireTimer(t, 2)
	require.Eventually(t, func() bool { return hintGauge(t, "a") == 0 }, 5*time.Second, time.Millisecond)
	require.True(t, s.peers["a"].has(d))
}

// TestHintHolderDropsAfterTransientFailures verifies that a persistent
// transient error still leads to the hint being dropped after
// MaximumDeliveryAttempts, but that each attempt is spaced by a
// backoff timer rather than being exhausted in a burst. This checks
// the batch-wide FilterMissing failure path with a non-infrastructure
// error code.
func TestHintHolderDropsAfterTransientFailures(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	d := newTestDigest("persist-transient")
	s.local.store(d, []byte("value"))
	// FindMissing keeps returning a transient, non-infrastructure
	// error and never recovers within the test.
	flaky := &flakyPod{
		memPod:    s.peers["a"],
		failErr:   status.Error(codes.DeadlineExceeded, "timeout"),
		failCount: 1000,
	}
	s = rebuildWithTarget(t, s, "a", flaky)

	failedBefore := counterValue(t, "failed")
	stop := s.run()
	defer stop()
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, []digest.Digest{d}))

	// Each failed attempt is followed by a backoff timer, instead of
	// all three running back-to-back.
	require.Eventually(t, func() bool { return s.clock.timerCount() >= 1 }, 5*time.Second, time.Millisecond)
	s.clock.fireTimer(t, 1)
	require.Eventually(t, func() bool { return s.clock.timerCount() >= 2 }, 5*time.Second, time.Millisecond)
	s.clock.fireTimer(t, 2)
	// After the third failed attempt the hint is dropped. A third
	// timer is created as well, as a failure was counted.
	require.Eventually(t, func() bool { return s.clock.timerCount() >= 3 }, 5*time.Second, time.Millisecond)
	require.Equal(t, 0.0, hintGauge(t, "a"))
	require.Equal(t, failedBefore+1, counterValue(t, "failed"))
	require.False(t, s.peers["a"].has(d))
}

// TestHintHolderInfrastructureErrorStillRequeuesWithoutCount verifies
// that an infrastructure error (Unavailable) from FilterMissing still
// requeues without counting an attempt and backs off, preserving the
// pre-fix behavior for the "target didn't answer" path.
func TestHintHolderInfrastructureErrorStillRequeuesWithoutCount(t *testing.T) {
	s := newHolderSetup(t, false, handoff.MaximumHints)
	d := newTestDigest("infra")
	s.local.store(d, []byte("value"))
	// The target is down, so FindMissing returns Unavailable, which is
	// an infrastructure error.
	s.peers["a"].setDown(true)

	stop := s.run()
	defer stop()
	require.NoError(t, s.holder.AddHints("a", handoff_pb.StorageType_CHUNK, []digest.Digest{d}))

	// The target doesn't answer, so the holder backs off without
	// counting failed attempts. The hint stays held indefinitely.
	failedBefore := counterValue(t, "failed")
	for n := 1; n <= handoff.MaximumDeliveryAttempts+1; n++ {
		require.Eventually(t, func() bool { return s.clock.timerCount() >= n }, 5*time.Second, time.Millisecond)
		s.clock.fireTimer(t, n)
	}
	require.Equal(t, 1.0, hintGauge(t, "a"))
	require.Equal(t, failedBefore, counterValue(t, "failed"))

	// Once the target answers, asking for the count makes the holder
	// try the target at once, instead of waiting out the backoff.
	s.peers["a"].setDown(false)
	require.Eventually(t, func() bool { return s.holder.CountHints("a") == 0 }, 5*time.Second, time.Millisecond)
	require.True(t, s.peers["a"].has(d))
}
