package sharding

import (
	"context"
	"encoding/binary"
	"errors"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	replicatedShardingPrometheusMetrics sync.Once

	replicatedShardingPuts = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_puts_total",
			Help:      "Number of Put() calls on replicated sharding, by how many of the item's two homes stored the value.",
		},
		[]string{"storage_type", "outcome"},
	)
	replicatedShardingHintRequests = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_hint_requests_total",
			Help:      "Number of requests to hold a hint for the home that missed a write, made after writes that only one home stored, by result.",
		},
		[]string{"storage_type", "result"},
	)
	replicatedShardingAttempts = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_attempts_total",
			Help:      "Number of calls replicated sharding made to one shard, by result.",
		},
		[]string{"storage_type", "backend", "result"},
	)
	replicatedShardingGetFallthroughs = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_get_fallthroughs_total",
			Help:      "Number of Get() calls on replicated sharding that also asked the item's other home, by why.",
		},
		[]string{"storage_type", "reason"},
	)
	replicatedShardingAsymmetric = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_asymmetric_total",
			Help:      "Number of items for which one home reported the item present and the other reported it missing.",
		},
		[]string{"storage_type", "operation"},
	)
)

// ReplicationPolicy describes how replicated sharding treats one type
// of store. The store's BlobAccessCreator supplies it.
type ReplicationPolicy struct {
	// ReadBothHomes makes Get() ask both of an item's homes in
	// parallel, and prefer the preferred home's value. It is meant
	// for stores that don't answer FindMissing(), such as the Action
	// Cache, where reading one home would leave the other's gaps
	// unfound. Other stores read one home and fall through to the
	// other.
	ReadBothHomes bool

	// HandoffStorageType is set for stores whose items are handed
	// off and repaired: a write that only one home stored leaves a
	// hint for the other with the home that stored it, and gaps that
	// lookups and reads find are repaired. Stores whose records are
	// rewritten as actions run leave it unset.
	HandoffStorageType handoff_pb.StorageType
}

// IsRepaired returns whether the store's items are handed off and
// repaired.
func (p ReplicationPolicy) IsRepaired() bool {
	return p.HandoffStorageType != handoff_pb.StorageType_STORAGE_TYPE_UNSPECIFIED
}

// HintSender asks a storage server to hold a hint: to copy an item it
// stores to the shard named by targetShardKey, which missed the item.
type HintSender interface {
	AddHint(ctx context.Context, targetShardKey string, blobDigest digest.Digest) error
}

type attemptMetrics struct {
	ok        prometheus.Counter
	notFound  prometheus.Counter
	failed    prometheus.Counter
	timedOut  prometheus.Counter
	cancelled prometheus.Counter
}

// errBackendTimeout is the cause with which an attempt's context is
// cancelled when the attempt is given up on after backendTimeout. It
// tells such attempts apart from those that ended because the caller
// went away, or because their answer was no longer needed.
var errBackendTimeout = errors.New("no response within the backend timeout")

// observe counts an attempt that ended. ctx is the context with which
// it was made.
func (m *attemptMetrics) observe(ctx context.Context, err error) {
	switch {
	case err == nil:
		m.ok.Inc()
	case status.Code(err) == codes.NotFound:
		m.notFound.Inc()
	case status.Code(err) == codes.Canceled || status.Code(err) == codes.DeadlineExceeded:
		if context.Cause(ctx) == errBackendTimeout {
			m.timedOut.Inc()
		} else {
			m.cancelled.Inc()
		}
	default:
		m.failed.Inc()
	}
}

type replicatedShardingBlobAccess[T any] struct {
	backends       []ShardBackend[T]
	selector       ReplicaSelector
	policy         ReplicationPolicy
	clock          clock.Clock
	backendTimeout time.Duration
	hintSenders    []HintSender
	repairer       Repairer

	getCapabilitiesRound atomic.Uint64

	attemptMetrics          []attemptMetrics
	putsBoth                prometheus.Counter
	putsOne                 prometheus.Counter
	putsNone                prometheus.Counter
	hintRequestsAccepted    prometheus.Counter
	hintRequestsFailed      prometheus.Counter
	getFallthroughsNotFound prometheus.Counter
	getFallthroughsError    prometheus.Counter
	getFallthroughsTimeout  prometheus.Counter
	asymmetricFindMissing   prometheus.Counter
	asymmetricGet           prometheus.Counter
}

// NewReplicatedShardingBlobAccess creates a BlobAccess that stores
// every item on two shards, its homes, chosen by a ReplicaSelector,
// and keeps working while one of them is down.
//
// Clients keep no record of failed shards between calls. Each call
// tries an item's homes afresh. backendTimeout is how long to wait on
// one home before also asking the other (Get), or before giving up on
// it once every other call has answered (Put, FindMissing, and Get on
// stores that read both homes). A slow home is never given up on while
// the other home hasn't answered or has failed, so a call that only the
// slow home can answer waits, up to the caller's deadline, as it would
// without replication.
//
// For stores that the policy says are repaired, hintSenders holds, for
// each backend, the client with which to ask that backend's storage
// server to hold hints; an entry may be nil when the backend can't be
// asked. repairer, which may be nil, is told about gaps that lookups
// and reads find.
func NewReplicatedShardingBlobAccess[T any](backends []ShardBackend[T], selector ReplicaSelector, policy ReplicationPolicy, clock clock.Clock, backendTimeout time.Duration, hintSenders []HintSender, repairer Repairer, storageTypeName string) blobstore.BlobAccess[T] {
	replicatedShardingPrometheusMetrics.Do(func() {
		prometheus.MustRegister(replicatedShardingPuts)
		prometheus.MustRegister(replicatedShardingHintRequests)
		prometheus.MustRegister(replicatedShardingAttempts)
		prometheus.MustRegister(replicatedShardingGetFallthroughs)
		prometheus.MustRegister(replicatedShardingAsymmetric)
	})

	ba := &replicatedShardingBlobAccess[T]{
		backends:       backends,
		selector:       selector,
		policy:         policy,
		clock:          clock,
		backendTimeout: backendTimeout,
		hintSenders:    hintSenders,
		repairer:       repairer,

		attemptMetrics: make([]attemptMetrics, 0, len(backends)),

		putsBoth: replicatedShardingPuts.WithLabelValues(storageTypeName, "both"),
		putsOne:  replicatedShardingPuts.WithLabelValues(storageTypeName, "one"),
		putsNone: replicatedShardingPuts.WithLabelValues(storageTypeName, "none"),

		hintRequestsAccepted: replicatedShardingHintRequests.WithLabelValues(storageTypeName, "accepted"),
		hintRequestsFailed:   replicatedShardingHintRequests.WithLabelValues(storageTypeName, "failed"),

		getFallthroughsNotFound: replicatedShardingGetFallthroughs.WithLabelValues(storageTypeName, "not_found"),
		getFallthroughsError:    replicatedShardingGetFallthroughs.WithLabelValues(storageTypeName, "error"),
		getFallthroughsTimeout:  replicatedShardingGetFallthroughs.WithLabelValues(storageTypeName, "timeout"),

		asymmetricFindMissing: replicatedShardingAsymmetric.WithLabelValues(storageTypeName, "find_missing"),
		asymmetricGet:         replicatedShardingAsymmetric.WithLabelValues(storageTypeName, "get"),
	}
	for _, backend := range backends {
		ba.attemptMetrics = append(ba.attemptMetrics, attemptMetrics{
			ok:        replicatedShardingAttempts.WithLabelValues(storageTypeName, backend.Key, "ok"),
			notFound:  replicatedShardingAttempts.WithLabelValues(storageTypeName, backend.Key, "not_found"),
			failed:    replicatedShardingAttempts.WithLabelValues(storageTypeName, backend.Key, "error"),
			timedOut:  replicatedShardingAttempts.WithLabelValues(storageTypeName, backend.Key, "timeout"),
			cancelled: replicatedShardingAttempts.WithLabelValues(storageTypeName, backend.Key, "cancelled"),
		})
	}
	if !policy.IsRepaired() {
		ba.hintSenders = nil
		ba.repairer = nil
	}
	return ba
}

// repair reports a gap: source has the item, and target lacks it.
func (ba *replicatedShardingBlobAccess[T]) repair(blobDigest digest.Digest, source, target int) {
	if ba.repairer != nil {
		ba.repairer.Repair(blobDigest, source, target)
	}
}

// sendHint asks the home that stored an item to hold a hint for the
// home that missed it, waiting at most backendTimeout. If that fails,
// the item has one copy until repair finds the gap.
func (ba *replicatedShardingBlobAccess[T]) sendHint(ctx context.Context, blobDigest digest.Digest, stored, missed int) {
	if ba.hintSenders == nil {
		return
	}
	hintSender := ba.hintSenders[stored]
	if hintSender == nil {
		ba.hintRequestsFailed.Inc()
		return
	}
	ctxWithTimeout, cancel := ba.clock.NewContextWithTimeout(ctx, ba.backendTimeout)
	defer cancel()
	if err := hintSender.AddHint(ctxWithTimeout, ba.backends[missed].Key, blobDigest); err != nil {
		ba.hintRequestsFailed.Inc()
		return
	}
	ba.hintRequestsAccepted.Inc()
}

// getHomes returns an item's two homes, preferred home first. Which
// home is preferred comes from hash bits that placement doesn't use,
// so that reads split evenly over the two homes and neither is a
// primary.
func (ba *replicatedShardingBlobAccess[T]) getHomes(blobDigest digest.Digest) (int, int) {
	hb := blobDigest.GetHashBytes()
	first, second := ba.selector.GetHomes(binary.BigEndian.Uint64(hb[:8]))
	if len(hb) >= 16 && binary.BigEndian.Uint64(hb[8:16])&1 != 0 {
		return second, first
	}
	return first, second
}

func (ba *replicatedShardingBlobAccess[T]) wrapError(index int, err error) error {
	return util.StatusWrapf(err, "Shard %s", ba.backends[index].Key)
}

func (ba *replicatedShardingBlobAccess[T]) newTimeoutError(index int) error {
	return ba.wrapError(index, status.Errorf(codes.Unavailable, "No response within %s, while other shards responded", ba.backendTimeout))
}

// combineErrors picks the error to return when no home could serve a
// call. A non-infrastructure error, such as PermissionDenied or the
// caller's cancellation, is returned as is. If every failure was an
// infrastructure error, the result is Unavailable.
func combineErrors(errs []error) error {
	for _, err := range errs {
		if !util.IsInfrastructureError(err) {
			return err
		}
	}
	messages := make([]string, 0, len(errs))
	for _, err := range errs {
		messages = append(messages, status.Convert(err).Message())
	}
	return status.Error(codes.Unavailable, strings.Join(messages, "; "))
}

type getResult[T any] struct {
	index int
	value T
	err   error
}

func (ba *replicatedShardingBlobAccess[T]) startGet(ctx context.Context, index int, blobDigest digest.Digest, results chan<- getResult[T]) {
	go func() {
		value, err := ba.backends[index].Backend.Get(ctx, blobDigest)
		ba.attemptMetrics[index].observe(ctx, err)
		if err != nil {
			err = ba.wrapError(index, err)
		}
		results <- getResult[T]{index: index, value: value, err: err}
	}()
}

func (ba *replicatedShardingBlobAccess[T]) Get(ctx context.Context, blobDigest digest.Digest) (T, error) {
	if ba.policy.ReadBothHomes {
		return ba.getFromBothHomes(ctx, blobDigest)
	}
	return ba.getFromOneHome(ctx, blobDigest)
}

// getFromOneHome asks the preferred home, and the other home when the
// preferred home says NotFound, fails with an infrastructure error, or
// hasn't answered within backendTimeout. In the last case the first
// request keeps running, and whichever home has the item first wins.
//
// Once one home says NotFound, the item is missing unless the other
// home has it. If that home still hasn't answered backendTimeout later,
// it is given up on.
func (ba *replicatedShardingBlobAccess[T]) getFromOneHome(ctx context.Context, blobDigest digest.Digest) (T, error) {
	var zero T
	preferred, other := ba.getHomes(blobDigest)
	ctxWithCancel, cancel := context.WithCancelCause(ctx)
	// Whether the preferred home has taken longer than backendTimeout,
	// and still hasn't answered, and whether the last home that hasn't
	// answered was given up on.
	preferredTimedOut, gaveUp := false, false
	defer func() {
		if preferredTimedOut || gaveUp {
			cancel(errBackendTimeout)
		} else {
			cancel(nil)
		}
	}()

	results := make(chan getResult[T], 2)
	ba.startGet(ctxWithCancel, preferred, blobDigest, results)
	timer, timerChannel := ba.clock.NewTimer(ba.backendTimeout)
	defer timer.Stop()

	pending, askedOther := 1, false
	var giveUpChannel <-chan time.Time
	var notFoundErr error
	notFoundIndex := -1
	var errs []error
	for pending > 0 {
		select {
		case result := <-results:
			pending--
			if result.index == preferred {
				preferredTimedOut = false
			}
			if result.err == nil {
				if notFoundErr != nil {
					// The other home lacks the item.
					ba.asymmetricGet.Inc()
					ba.repair(blobDigest, result.index, notFoundIndex)
				}
				return result.value, nil
			}
			if status.Code(result.err) == codes.NotFound {
				if notFoundErr == nil {
					notFoundErr = result.err
					notFoundIndex = result.index
				}
				if !askedOther {
					ba.getFallthroughsNotFound.Inc()
				}
			} else if util.IsInfrastructureError(result.err) {
				errs = append(errs, result.err)
				if !askedOther {
					ba.getFallthroughsError.Inc()
				}
			} else {
				// The caller's cancellation, or an error
				// the other home would return as well.
				return zero, result.err
			}
			if !askedOther {
				askedOther = true
				ba.startGet(ctxWithCancel, other, blobDigest, results)
				pending++
			}
			if pending > 0 && notFoundErr != nil {
				var giveUpTimer clock.Timer
				giveUpTimer, giveUpChannel = ba.clock.NewTimer(ba.backendTimeout)
				defer giveUpTimer.Stop()
			}
		case <-timerChannel:
			timerChannel = nil
			if !askedOther {
				askedOther = true
				preferredTimedOut = true
				ba.getFallthroughsTimeout.Inc()
				ba.startGet(ctxWithCancel, other, blobDigest, results)
				pending++
			}
		case <-giveUpChannel:
			gaveUp = true
			return zero, notFoundErr
		}
	}
	// Neither home had the item. A home that answered NotFound
	// counts for more than one that couldn't be reached.
	if notFoundErr != nil {
		return zero, notFoundErr
	}
	return zero, combineErrors(errs)
}

// getFromBothHomes asks both homes in parallel and returns the
// preferred home's value if it has one. A home that still hasn't
// answered backendTimeout after the other did is given up on. If the
// other home failed, only this home can answer, and it is waited for.
func (ba *replicatedShardingBlobAccess[T]) getFromBothHomes(ctx context.Context, blobDigest digest.Digest) (T, error) {
	var zero T
	preferred, other := ba.getHomes(blobDigest)
	ctxWithCancel, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	results := make(chan getResult[T], 2)
	ba.startGet(ctxWithCancel, preferred, blobDigest, results)
	ba.startGet(ctxWithCancel, other, blobDigest, results)

	var byIndex [2]*getResult[T]
	slot := func(index int) int {
		if index == preferred {
			return 0
		}
		return 1
	}
	first := <-results
	byIndex[slot(first.index)] = &first
	var timerChannel <-chan time.Time
	if first.err == nil || status.Code(first.err) == codes.NotFound {
		var timer clock.Timer
		timer, timerChannel = ba.clock.NewTimer(ba.backendTimeout)
		defer timer.Stop()
	}
	select {
	case second := <-results:
		byIndex[slot(second.index)] = &second
	case <-timerChannel:
		cancel(errBackendTimeout)
		missing := preferred
		if first.index == preferred {
			missing = other
		}
		byIndex[slot(missing)] = &getResult[T]{index: missing, err: ba.newTimeoutError(missing)}
	}

	for _, result := range byIndex {
		if result.err == nil {
			if r := byIndex[1-slot(result.index)]; status.Code(r.err) == codes.NotFound {
				// Fill the gap. A home that holds a
				// different result is left alone.
				ba.asymmetricGet.Inc()
				ba.repair(blobDigest, result.index, r.index)
			}
			return result.value, nil
		}
	}
	errs := []error{byIndex[0].err, byIndex[1].err}
	for _, err := range errs {
		if code := status.Code(err); code != codes.NotFound && !util.IsInfrastructureError(err) {
			return zero, err
		}
	}
	for _, err := range errs {
		if status.Code(err) == codes.NotFound {
			return zero, err
		}
	}
	return zero, combineErrors(errs)
}

func (ba *replicatedShardingBlobAccess[T]) Put(ctx context.Context, blobDigest digest.Digest, value T) error {
	first, second := ba.selector.GetHomes(binary.BigEndian.Uint64(blobDigest.GetHashBytes()[:8]))
	homes := [2]int{first, second}

	type putResult struct {
		slot int
		err  error
	}
	results := make(chan putResult, 2)
	var cancels [2]context.CancelCauseFunc
	for slot, index := range homes {
		ctxWithCancel, cancel := context.WithCancelCause(ctx)
		cancels[slot] = cancel
		defer cancel(nil)
		go func() {
			err := ba.backends[index].Backend.Put(ctxWithCancel, blobDigest, value)
			ba.attemptMetrics[index].observe(ctxWithCancel, err)
			if err != nil {
				err = ba.wrapError(index, err)
			}
			results <- putResult{slot: slot, err: err}
		}()
	}

	var errs [2]error
	r := <-results
	errs[r.slot] = r.err
	if r.err == nil {
		// One home has stored the value. Wait for the other,
		// but only for so long.
		timer, timerChannel := ba.clock.NewTimer(ba.backendTimeout)
		select {
		case r2 := <-results:
			timer.Stop()
			errs[r2.slot] = r2.err
		case <-timerChannel:
			cancels[1-r.slot](errBackendTimeout)
			errs[1-r.slot] = ba.newTimeoutError(homes[1-r.slot])
		}
	} else {
		// The other home is the only one left that can store
		// the value. Wait for it, up to the caller's deadline.
		r2 := <-results
		errs[r2.slot] = r2.err
	}

	switch {
	case errs[0] == nil && errs[1] == nil:
		ba.putsBoth.Inc()
		return nil
	case errs[0] == nil || errs[1] == nil:
		// A degraded write: the item has one copy until the
		// missed home receives it. Ask the home that stored it
		// to hand it over.
		ba.putsOne.Inc()
		if errs[0] == nil {
			ba.sendHint(ctx, blobDigest, homes[0], homes[1])
		} else {
			ba.sendHint(ctx, blobDigest, homes[1], homes[0])
		}
		return nil
	default:
		ba.putsNone.Inc()
		return combineErrors(errs[:])
	}
}

type findMissingResult struct {
	index   int
	missing digest.Set
	err     error
}

// FindMissing sends every digest to both of its homes, one call per
// shard, and decides each digest from the two answers:
//
//   - present if either home reports it present;
//   - missing if both homes report it missing, or one does and the
//     other's call failed;
//   - unresolved if both homes' calls failed.
//
// The call fails only if a digest is unresolved. A shard's call that
// is still running backendTimeout after every other call returned is
// given up on, and counts as failed, unless one of its digests depends
// on it because the digest's other home failed.
func (ba *replicatedShardingBlobAccess[T]) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	if digests.Empty() {
		return digest.EmptySet, nil
	}

	items := digests.Items()
	homes := make([][2]int, 0, len(items))
	digestsPerBackend := make([]digest.SetBuilder, 0, len(ba.backends))
	for range ba.backends {
		digestsPerBackend = append(digestsPerBackend, digest.NewSetBuilder(2*len(items)/len(ba.backends)+1))
	}
	for _, blobDigest := range items {
		first, second := ba.selector.GetHomes(binary.BigEndian.Uint64(blobDigest.GetHashBytes()[:8]))
		homes = append(homes, [2]int{first, second})
		digestsPerBackend[first].Add(blobDigest)
		digestsPerBackend[second].Add(blobDigest)
	}

	ctxWithCancel, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	results := make(chan findMissingResult, len(ba.backends))
	outstanding := 0
	for index, builder := range digestsPerBackend {
		if builder.Length() == 0 {
			continue
		}
		backendDigests := builder.Build()
		outstanding++
		go func() {
			missing, err := ba.backends[index].Backend.FindMissing(ctxWithCancel, backendDigests)
			ba.attemptMetrics[index].observe(ctxWithCancel, err)
			if err != nil {
				err = ba.wrapError(index, err)
			}
			results <- findMissingResult{index: index, missing: missing, err: err}
		}()
	}

	answers := make([]*findMissingResult, len(ba.backends))
	// lastCallIsNeeded returns whether a digest can only be decided by
	// the one call that is left, because its other home failed.
	lastCallIsNeeded := func() bool {
		for _, h := range homes {
			for slot, index := range h {
				if answers[index] == nil && answers[h[1-slot]].err != nil {
					return true
				}
			}
		}
		return false
	}
	var timerChannel <-chan time.Time
	for outstanding > 0 {
		if outstanding == 1 && !lastCallIsNeeded() {
			var timer clock.Timer
			timer, timerChannel = ba.clock.NewTimer(ba.backendTimeout)
			defer timer.Stop()
		}
		select {
		case result := <-results:
			outstanding--
			answers[result.index] = &result
		case <-timerChannel:
			// Give up on the one call that is left. Its
			// goroutine still completes into the buffered
			// channel, which is discarded.
			cancel(errBackendTimeout)
			for index, builder := range digestsPerBackend {
				if builder.Length() > 0 && answers[index] == nil {
					answers[index] = &findMissingResult{index: index, err: ba.newTimeoutError(index)}
				}
			}
			outstanding = 0
		}
	}

	missingPerBackend := make([]map[digest.Digest]struct{}, len(ba.backends))
	for index, answer := range answers {
		if answer != nil && answer.err == nil {
			m := make(map[digest.Digest]struct{}, answer.missing.Length())
			for _, d := range answer.missing.Items() {
				m[d] = struct{}{}
			}
			missingPerBackend[index] = m
		}
	}

	missing := digest.NewSetBuilder(0)
	var unresolvedErrs []error
	for i, blobDigest := range items {
		answered, present, presentIndex := 0, 0, -1
		for _, index := range homes[i] {
			if m := missingPerBackend[index]; m != nil {
				answered++
				if _, ok := m[blobDigest]; !ok {
					present++
					presentIndex = index
				}
			}
		}
		switch {
		case present > 0:
			if answered == 2 && present == 1 {
				ba.asymmetricFindMissing.Inc()
				missingIndex := homes[i][0]
				if missingIndex == presentIndex {
					missingIndex = homes[i][1]
				}
				ba.repair(blobDigest, presentIndex, missingIndex)
			}
		case answered > 0:
			missing.Add(blobDigest)
		default:
			unresolvedErrs = append(unresolvedErrs, answers[homes[i][0]].err, answers[homes[i][1]].err)
		}
	}
	if len(unresolvedErrs) > 0 {
		return digest.EmptySet, combineErrors(unresolvedErrs)
	}
	return missing.Build(), nil
}

// Prefetch asks each digest's preferred home only. It is best effort:
// errors other than the caller's cancellation are logged, not
// returned.
func (ba *replicatedShardingBlobAccess[T]) Prefetch(ctx context.Context, digests digest.Set) error {
	digestsPerBackend := make([]digest.SetBuilder, 0, len(ba.backends))
	for range ba.backends {
		digestsPerBackend = append(digestsPerBackend, digest.NewSetBuilder(digests.Length()/len(ba.backends)+1))
	}
	for _, blobDigest := range digests.Items() {
		preferred, _ := ba.getHomes(blobDigest)
		digestsPerBackend[preferred].Add(blobDigest)
	}

	var wg sync.WaitGroup
	for index, builder := range digestsPerBackend {
		if builder.Length() == 0 {
			continue
		}
		backendDigests := builder.Build()
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := ba.backends[index].Backend.Prefetch(ctx, backendDigests); err != nil && ctx.Err() == nil {
				log.Printf("Shard %s: Prefetch failed: %s", ba.backends[index].Key, err)
			}
		}()
	}
	wg.Wait()
	return util.StatusFromContext(ctx)
}

// GetCapabilities spreads requests over the shards, as plain sharding
// does. It also asks the next shard when the first one fails with an
// infrastructure error, or hasn't answered within backendTimeout. In
// the latter case the first request keeps running, and whichever shard
// answers first wins.
func (ba *replicatedShardingBlobAccess[T]) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	ctxWithCancel, cancel := context.WithCancel(ctx)
	defer cancel()

	type capabilitiesResult struct {
		capabilities *remoteexecution.ServerCapabilities
		err          error
	}
	results := make(chan capabilitiesResult, 2)
	start := func(index int) {
		go func() {
			capabilities, err := ba.backends[index].Backend.GetCapabilities(ctxWithCancel, instanceName)
			if err != nil {
				err = ba.wrapError(index, err)
			}
			results <- capabilitiesResult{capabilities: capabilities, err: err}
		}()
	}
	index := ba.selector.GetShard(ba.getCapabilitiesRound.Add(1))
	start(index)
	timer, timerChannel := ba.clock.NewTimer(ba.backendTimeout)
	defer timer.Stop()

	pending, askedNext := 1, false
	var errs []error
	for pending > 0 {
		select {
		case result := <-results:
			pending--
			if result.err == nil {
				return result.capabilities, nil
			}
			if !util.IsInfrastructureError(result.err) {
				return nil, result.err
			}
			errs = append(errs, result.err)
		case <-timerChannel:
			timerChannel = nil
		}
		if !askedNext {
			askedNext = true
			start((index + 1) % len(ba.backends))
			pending++
		}
	}
	return nil, combineErrors(errs)
}
