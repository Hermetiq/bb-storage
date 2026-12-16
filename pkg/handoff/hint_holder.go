package handoff

import (
	"context"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	handoff_pb "github.com/buildbarn/bb-storage/pkg/proto/handoff"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Limits of hinted handoff. They are fixed in code rather than
// configured, as starting points to be measured in production.
const (
	// MaximumHints is how many hints a storage server holds across
	// all targets, about 20 MB. When full, new hints are dropped.
	MaximumHints = 200000
	// DeliveryConcurrency is how many items are copied to one target
	// at a time.
	DeliveryConcurrency = 4
	// MinimumBackoff and MaximumBackoff bound how long the holder
	// waits before trying a target that didn't answer again.
	MinimumBackoff = time.Second
	MaximumBackoff = 30 * time.Second
	// MaximumDeliveryAttempts is how often the holder tries to copy
	// an item before it drops the hint, so that a copy that can't
	// succeed doesn't keep its target from becoming ready.
	MaximumDeliveryAttempts = 3
	// DrainTimeout is how long a storage server that is stopping
	// delivers its hints, before its final sync.
	DrainTimeout = 15 * time.Second

	deliveryBatchSize = 1000
)

var (
	hintHolderPrometheusMetrics sync.Once

	hintHolderHints = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "handoff",
			Name:      "hints",
			Help:      "Number of hints held for each target shard, including those being delivered.",
		},
		[]string{"target"},
	)
	hintHolderHintsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "handoff",
			Name:      "hints_total",
			Help:      "Number of hints, by what became of them.",
		},
		[]string{"result"},
	)
)

type hintKey struct {
	storageType handoff_pb.StorageType
	digest      digest.Digest
}

type hintTarget struct {
	name string
	// Failed delivery attempts of every hint held for the target,
	// including those being delivered.
	held map[hintKey]int
	// Hints waiting for delivery, in the order they were added.
	pending []hintKey
	// Signalled when hints are added.
	added chan struct{}
	// Signalled when the target asks how many hints are held for
	// it, which shows that it answers again.
	asked chan struct{}
	gauge prometheus.Gauge
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// HintHolder holds hints on a storage server: items this server stores
// that another shard missed, because that shard was down when a client
// wrote them. It copies the items to the shard once it answers again.
//
// Hints are kept in memory. A holder that crashes loses them, and
// repair is the backstop.
type HintHolder struct {
	stores       map[handoff_pb.StorageType]Store
	clock        clock.Clock
	maximumHints int
	// This server's peers. Peers are never added or removed.
	targets map[string]*hintTarget

	lock      sync.Mutex
	totalHeld int
	closed    bool
	delivered uint64
	dropped   uint64

	added          prometheus.Counter
	deliveredTotal prometheus.Counter
	skipped        prometheus.Counter
	droppedFull    prometheus.Counter
	droppedMissing prometheus.Counter
	failed         prometheus.Counter
}

// NewHintHolder creates a HintHolder that delivers hints to the given
// peers, reading items from and writing them through the stores given
// for each storage type.
func NewHintHolder(stores map[handoff_pb.StorageType]Store, peers []string, clock clock.Clock, maximumHints int) *HintHolder {
	hintHolderPrometheusMetrics.Do(func() {
		prometheus.MustRegister(hintHolderHints)
		prometheus.MustRegister(hintHolderHintsTotal)
	})

	h := &HintHolder{
		stores:       stores,
		clock:        clock,
		maximumHints: maximumHints,
		targets:      map[string]*hintTarget{},

		added:          hintHolderHintsTotal.WithLabelValues("added"),
		deliveredTotal: hintHolderHintsTotal.WithLabelValues("delivered"),
		skipped:        hintHolderHintsTotal.WithLabelValues("skipped"),
		droppedFull:    hintHolderHintsTotal.WithLabelValues("dropped_full"),
		droppedMissing: hintHolderHintsTotal.WithLabelValues("dropped_missing"),
		failed:         hintHolderHintsTotal.WithLabelValues("failed"),
	}
	for _, peer := range peers {
		t := &hintTarget{
			name:  peer,
			held:  map[hintKey]int{},
			added: make(chan struct{}, 1),
			asked: make(chan struct{}, 1),
			gauge: hintHolderHints.WithLabelValues(peer),
		}
		t.gauge.Set(0)
		h.targets[peer] = t
	}
	return h
}

// AddHints asks the holder to copy items to a target that missed them.
// Items already held for the target are not added again. When the
// holder is full, new hints are dropped and counted.
//
// Hints for a target that isn't a peer are refused, as they can't be
// delivered. Such a target may be a storage server that was added after
// this one started. If hints were held for it, it would wait for them
// forever before reporting itself ready.
func (h *HintHolder) AddHints(target string, storageType handoff_pb.StorageType, digests []digest.Digest) error {
	if _, ok := h.stores[storageType]; !ok {
		return status.Errorf(codes.InvalidArgument, "Storage type %s is not handed off by this server", storageType)
	}
	t, ok := h.targets[target]
	if !ok {
		return status.Errorf(codes.FailedPrecondition, "Shard %#v is not a peer of this storage server, so hints for it can't be delivered", target)
	}

	h.lock.Lock()
	defer h.lock.Unlock()
	if h.closed {
		return status.Error(codes.Unavailable, "This server is shutting down, and no longer holds hints")
	}
	addedAny := false
	for _, blobDigest := range digests {
		key := hintKey{storageType: storageType, digest: blobDigest}
		if _, ok := t.held[key]; ok {
			continue
		}
		if h.totalHeld >= h.maximumHints {
			h.droppedFull.Inc()
			h.dropped++
			continue
		}
		t.held[key] = 0
		t.pending = append(t.pending, key)
		h.totalHeld++
		h.added.Inc()
		addedAny = true
	}
	t.gauge.Set(float64(len(t.held)))
	if addedAny {
		signal(t.added)
	}
	return nil
}

// CountHints returns how many hints are held for a target, including
// those being delivered. As only a target that answers asks, it also
// makes the holder try the target at once, instead of waiting out its
// backoff.
func (h *HintHolder) CountHints(target string) uint64 {
	h.lock.Lock()
	defer h.lock.Unlock()
	t, ok := h.targets[target]
	if !ok {
		return 0
	}
	if len(t.held) > 0 {
		signal(t.asked)
	}
	return uint64(len(t.held))
}

// takeBatch removes the next hints to deliver from the target's
// pending list. They stay held until delivery ends.
func (h *HintHolder) takeBatch(t *hintTarget) []hintKey {
	h.lock.Lock()
	defer h.lock.Unlock()
	n := len(t.pending)
	if n == 0 {
		return nil
	}
	if n > deliveryBatchSize {
		n = deliveryBatchSize
	}
	batch := append([]hintKey(nil), t.pending[:n]...)
	if n == len(t.pending) {
		t.pending = nil
	} else {
		t.pending = t.pending[n:]
	}
	return batch
}

// requeue puts hints back on the target's pending list, without
// counting a failed attempt.
func (h *HintHolder) requeue(t *hintTarget, keys []hintKey) {
	if len(keys) == 0 {
		return
	}
	h.lock.Lock()
	defer h.lock.Unlock()
	t.pending = append(t.pending, keys...)
}

// finish stops holding a hint.
func (h *HintHolder) finish(t *hintTarget, key hintKey, result prometheus.Counter, delivered bool) {
	h.lock.Lock()
	defer h.lock.Unlock()
	if _, ok := t.held[key]; !ok {
		return
	}
	delete(t.held, key)
	h.totalHeld--
	t.gauge.Set(float64(len(t.held)))
	result.Inc()
	if delivered {
		h.delivered++
	} else {
		h.dropped++
	}
}

// fail counts a failed delivery attempt, and drops the hint once it
// has failed MaximumDeliveryAttempts times.
func (h *HintHolder) fail(t *hintTarget, key hintKey) {
	h.lock.Lock()
	defer h.lock.Unlock()
	attempts, ok := t.held[key]
	if !ok {
		return
	}
	attempts++
	if attempts >= MaximumDeliveryAttempts {
		delete(t.held, key)
		h.totalHeld--
		t.gauge.Set(float64(len(t.held)))
		h.failed.Inc()
		h.dropped++
		return
	}
	t.held[key] = attempts
	t.pending = append(t.pending, key)
}

// dropAll drops every hint held for a target.
func (h *HintHolder) dropAll(t *hintTarget) int {
	h.lock.Lock()
	defer h.lock.Unlock()
	n := len(t.held)
	h.totalHeld -= n
	h.dropped += uint64(n)
	h.failed.Add(float64(n))
	t.held = map[hintKey]int{}
	t.pending = nil
	t.gauge.Set(0)
	return n
}

// deliverBatch delivers a batch of hints to a target. It returns two
// flags:
//   - targetDown is true if the target didn't answer (an infrastructure
//     error), in which case the hints it couldn't try are held again
//     without counting an attempt.
//   - anyFailed is true if at least one hint failed a delivery attempt
//     (a non-infrastructure error), in which case it was counted (or
//     dropped once it reaches MaximumDeliveryAttempts) and requeued.
func (h *HintHolder) deliverBatch(ctx context.Context, t *hintTarget, batch []hintKey) (targetDown, anyFailed bool) {
	// Group the hints by storage type, keeping their order.
	var storageTypes []handoff_pb.StorageType
	byStorageType := map[handoff_pb.StorageType][]hintKey{}
	for _, key := range batch {
		if _, ok := byStorageType[key.storageType]; !ok {
			storageTypes = append(storageTypes, key.storageType)
		}
		byStorageType[key.storageType] = append(byStorageType[key.storageType], key)
	}

	for i, storageType := range storageTypes {
		keys := byStorageType[storageType]
		store := h.stores[storageType]
		digests := make([]digest.Digest, 0, len(keys))
		for _, key := range keys {
			digests = append(digests, key.digest)
		}

		missing, err := store.FilterMissing(ctx, t.name, digests)
		if err != nil {
			if ctx.Err() != nil || util.IsInfrastructureError(err) {
				// The target doesn't answer, or this
				// server is stopping. Try again later.
				for _, laterStorageType := range storageTypes[i:] {
					h.requeue(t, byStorageType[laterStorageType])
				}
				return ctx.Err() == nil, anyFailed
			}
			for _, key := range keys {
				h.fail(t, key)
			}
			anyFailed = true
			continue
		}

		missingSet := make(map[digest.Digest]struct{}, len(missing))
		for _, blobDigest := range missing {
			missingSet[blobDigest] = struct{}{}
		}
		var toCopy []hintKey
		for _, key := range keys {
			if _, ok := missingSet[key.digest]; ok {
				toCopy = append(toCopy, key)
			} else {
				h.finish(t, key, h.skipped, true)
			}
		}

		var wg sync.WaitGroup
		var lock sync.Mutex
		semaphore := make(chan struct{}, DeliveryConcurrency)
		for _, key := range toCopy {
			semaphore <- struct{}{}
			wg.Add(1)
			go func() {
				defer func() {
					<-semaphore
					wg.Done()
				}()
				copied, err := store.Copy(ctx, t.name, key.digest)
				switch {
				case err == nil && copied:
					h.finish(t, key, h.deliveredTotal, true)
				case err == nil:
					// This server no longer has the
					// item, as it aged out.
					h.finish(t, key, h.droppedMissing, false)
				case ctx.Err() != nil:
					h.requeue(t, []hintKey{key})
				default:
					h.fail(t, key)
					lock.Lock()
					anyFailed = true
					if util.IsInfrastructureError(err) {
						targetDown = true
					}
					lock.Unlock()
				}
			}()
		}
		wg.Wait()
		if ctx.Err() != nil {
			for _, laterStorageType := range storageTypes[i+1:] {
				h.requeue(t, byStorageType[laterStorageType])
			}
			return false, anyFailed
		}
	}
	return targetDown, anyFailed
}

// deliverLoop delivers hints to one target until ctx is done, backing
// off while the target doesn't answer, and after each delivery whose
// attempts failed, so that a burst of transient errors can't exhaust
// the attempt budget at once.
func (h *HintHolder) deliverLoop(ctx context.Context, t *hintTarget) {
	backoff := MinimumBackoff
	for {
		batch := h.takeBatch(t)
		if len(batch) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-t.added:
				continue
			case <-t.asked:
				continue
			}
		}
		targetDown, anyFailed := h.deliverBatch(ctx, t, batch)
		if !targetDown && !anyFailed {
			// Made progress without failures. Take the next
			// batch at once.
			if ctx.Err() != nil {
				return
			}
			backoff = MinimumBackoff
			continue
		}
		if ctx.Err() != nil {
			return
		}
		if anyFailed && !targetDown {
			// Space retries of failed attempts out by a short,
			// fixed delay, instead of retrying in a burst. The
			// doubling backoff used while the target is down
			// isn't applied here: the target answered, so the
			// failure may be transient and clear quickly.
			backoff = MinimumBackoff
		}
		timer, timerChannel := h.clock.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timerChannel:
		case <-t.asked:
			timer.Stop()
		}
		backoff *= 2
		if backoff > MaximumBackoff {
			backoff = MaximumBackoff
		}
	}
}

// Run delivers hints to the holder's peers until ctx is done. It then
// delivers what is left to every peer that answers, for at most
// DrainTimeout, drops the rest and logs what it dropped, and only then
// returns.
//
// Run it in the program's main group, alongside the gRPC servers, so
// that the storage server's final sync waits for the drain: once that
// sync completes, the local stores refuse writes, which reading an
// item from an old block needs.
func (h *HintHolder) Run(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
	var wg sync.WaitGroup
	for _, t := range h.targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.deliverLoop(ctx, t)
		}()
	}
	<-ctx.Done()
	wg.Wait()
	h.Drain()
	return nil
}

// Drain delivers the hints held to every target that answers, for at
// most DrainTimeout, giving up at once on targets that don't answer.
// It then drops whatever is still held, logs what it delivered and
// dropped, and refuses further hints.
func (h *HintHolder) Drain() {
	start := h.clock.Now()
	ctx, cancel := h.clock.NewContextWithTimeout(context.Background(), DrainTimeout)
	defer cancel()

	h.lock.Lock()
	deliveredBefore, droppedBefore := h.delivered, h.dropped
	var targets []*hintTarget
	for _, t := range h.targets {
		if len(t.held) > 0 {
			targets = append(targets, t)
		}
	}
	h.lock.Unlock()

	var droppedLock sync.Mutex
	droppedPerTarget := map[string]int{}
	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				batch := h.takeBatch(t)
				if len(batch) == 0 {
					return
				}
				targetDown, _ := h.deliverBatch(ctx, t, batch)
				if targetDown {
					// The target doesn't answer. Give up
					// on it at once.
					n := h.dropAll(t)
					droppedLock.Lock()
					droppedPerTarget[t.name] += n
					droppedLock.Unlock()
					return
				}
				if ctx.Err() != nil {
					return
				}
			}
		}()
	}
	wg.Wait()

	// Refuse further hints, and drop what is left, including hints
	// that calls still in flight added during the drain.
	h.lock.Lock()
	h.closed = true
	all := make([]*hintTarget, 0, len(h.targets))
	for _, t := range h.targets {
		all = append(all, t)
	}
	h.lock.Unlock()
	for _, t := range all {
		if n := h.dropAll(t); n > 0 {
			droppedPerTarget[t.name] += n
			if !containsTarget(targets, t) {
				targets = append(targets, t)
			}
		}
	}
	h.lock.Lock()
	delivered, dropped := h.delivered-deliveredBefore, h.dropped-droppedBefore
	h.lock.Unlock()

	if len(targets) == 0 {
		return
	}
	names := make([]string, 0, len(targets))
	for _, t := range targets {
		names = append(names, t.name)
	}
	sort.Strings(names)
	log.Printf("Handoff drain took %s for targets %v: %d hints delivered or already present, %d dropped", h.clock.Now().Sub(start), names, delivered, dropped)
	for _, name := range names {
		if n := droppedPerTarget[name]; n > 0 {
			log.Printf("Handoff drain: dropped %d hints for %#v", n, name)
		}
	}
}

func containsTarget(targets []*hintTarget, t *hintTarget) bool {
	for _, other := range targets {
		if other == t {
			return true
		}
	}
	return false
}
