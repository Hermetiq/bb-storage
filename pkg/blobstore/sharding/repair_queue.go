package sharding

import (
	"context"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RepairCopyTimeout bounds one repair copy, so that a shard that hangs
// can't hold a repair worker forever. Repairs have no caller whose
// deadline could bound them.
const RepairCopyTimeout = time.Minute

// repairScanDepth is how far into a target's queue a worker looks for
// an entry whose source shard has room, before it moves on to the next
// target.
const repairScanDepth = 8

var (
	repairQueuePrometheusMetrics sync.Once

	repairQueueRepairs = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_repairs_total",
			Help:      "Number of copies between an item's two homes, by what became of them.",
		},
		[]string{"storage_type", "result"},
	)
	repairQueueEntries = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_repair_queue_entries",
			Help:      "Number of copies waiting in the repair queue.",
		},
		[]string{"storage_type"},
	)
)

// Repairer is told about items that one of their homes has and the
// other lacks. It returns at once; the copy, if any, happens later.
type Repairer interface {
	Repair(blobDigest digest.Digest, source, target int)
}

type repairKey struct {
	digest digest.Digest
	target int
}

type repairEntry struct {
	digest digest.Digest
	source int
}

// RepairQueue is a Repairer that copies items between the backends of
// a replicated sharding blob access in the background.
//
// It holds at most maximumQueueSize copies, de-duplicated by digest
// and target while queued, and drops new ones when full: lookups and
// reads find a dropped gap again. Copies run on a fixed number of
// workers, with at most maximumConcurrencyPerShard copies in flight
// from, or into, any one shard.
//
// Before copying, a worker asks the target whether it already has the
// item, and skips the copy if it does: through FindMissing(), or for
// stores without it, such as the Action Cache, through Get(). An item
// the target already has is never overwritten.
//
// Copies are made with the context that Run() is given, so they carry
// no metadata of the request that found the gap.
type RepairQueue[T any] struct {
	backends                   []ShardBackend[T]
	checkWithGet               bool
	clock                      clock.Clock
	maximumQueueSize           int
	maximumConcurrencyPerShard int

	lock       sync.Mutex
	perTarget  [][]repairEntry
	queued     map[repairKey]struct{}
	size       int
	inFlight   []int
	nextTarget int
	changed    chan struct{}

	queuedTotal prometheus.Counter
	skipped     prometheus.Counter
	dropped     prometheus.Counter
	copied      prometheus.Counter
	failed      prometheus.Counter
	entries     prometheus.Gauge
}

// NewRepairQueue creates a RepairQueue. Start its workers by running
// Run().
func NewRepairQueue[T any](backends []ShardBackend[T], checkWithGet bool, clock clock.Clock, maximumQueueSize, maximumConcurrencyPerShard int, storageTypeName string) *RepairQueue[T] {
	repairQueuePrometheusMetrics.Do(func() {
		prometheus.MustRegister(repairQueueRepairs)
		prometheus.MustRegister(repairQueueEntries)
	})
	rq := &RepairQueue[T]{
		backends:                   backends,
		checkWithGet:               checkWithGet,
		clock:                      clock,
		maximumQueueSize:           maximumQueueSize,
		maximumConcurrencyPerShard: maximumConcurrencyPerShard,

		perTarget: make([][]repairEntry, len(backends)),
		queued:    map[repairKey]struct{}{},
		inFlight:  make([]int, len(backends)),
		changed:   make(chan struct{}),

		queuedTotal: repairQueueRepairs.WithLabelValues(storageTypeName, "queued"),
		skipped:     repairQueueRepairs.WithLabelValues(storageTypeName, "skipped"),
		dropped:     repairQueueRepairs.WithLabelValues(storageTypeName, "dropped"),
		copied:      repairQueueRepairs.WithLabelValues(storageTypeName, "copied"),
		failed:      repairQueueRepairs.WithLabelValues(storageTypeName, "failed"),
		entries:     repairQueueEntries.WithLabelValues(storageTypeName),
	}
	rq.entries.Set(0)
	return rq
}

// notifyLocked wakes up workers waiting for work or for room. The
// caller must hold the lock.
func (rq *RepairQueue[T]) notifyLocked() {
	close(rq.changed)
	rq.changed = make(chan struct{})
}

// Repair queues a copy of an item from source to target.
func (rq *RepairQueue[T]) Repair(blobDigest digest.Digest, source, target int) {
	key := repairKey{digest: blobDigest, target: target}
	rq.lock.Lock()
	defer rq.lock.Unlock()
	if _, ok := rq.queued[key]; ok {
		return
	}
	if rq.size >= rq.maximumQueueSize {
		rq.dropped.Inc()
		return
	}
	rq.queued[key] = struct{}{}
	rq.perTarget[target] = append(rq.perTarget[target], repairEntry{digest: blobDigest, source: source})
	rq.size++
	rq.entries.Set(float64(rq.size))
	rq.queuedTotal.Inc()
	rq.notifyLocked()
}

// take removes the next copy that the per-shard limits allow, going
// round the targets in turn. If there is none, it returns a channel
// that is closed when that may have changed.
func (rq *RepairQueue[T]) take() (repairEntry, int, bool, <-chan struct{}) {
	rq.lock.Lock()
	defer rq.lock.Unlock()
	n := len(rq.perTarget)
	for i := 0; i < n; i++ {
		target := (rq.nextTarget + i) % n
		queue := rq.perTarget[target]
		if len(queue) == 0 || rq.inFlight[target] >= rq.maximumConcurrencyPerShard {
			continue
		}
		for j := 0; j < len(queue) && j < repairScanDepth; j++ {
			entry := queue[j]
			if rq.inFlight[entry.source] >= rq.maximumConcurrencyPerShard {
				continue
			}
			copy(queue[j:], queue[j+1:])
			queue = queue[:len(queue)-1]
			if len(queue) == 0 {
				queue = nil
			}
			rq.perTarget[target] = queue
			delete(rq.queued, repairKey{digest: entry.digest, target: target})
			rq.size--
			rq.entries.Set(float64(rq.size))
			rq.inFlight[target]++
			rq.inFlight[entry.source]++
			rq.nextTarget = (target + 1) % n
			return entry, target, true, nil
		}
	}
	return repairEntry{}, 0, false, rq.changed
}

func (rq *RepairQueue[T]) release(source, target int) {
	rq.lock.Lock()
	defer rq.lock.Unlock()
	rq.inFlight[target]--
	rq.inFlight[source]--
	rq.notifyLocked()
}

// copyItem copies one item from source to target, unless the target
// already has it.
func (rq *RepairQueue[T]) copyItem(ctx context.Context, blobDigest digest.Digest, source, target int) {
	ctxWithTimeout, cancel := rq.clock.NewContextWithTimeout(ctx, RepairCopyTimeout)
	defer cancel()
	sourceBackend := rq.backends[source].Backend
	targetBackend := rq.backends[target].Backend

	if rq.checkWithGet {
		if _, err := targetBackend.Get(ctxWithTimeout, blobDigest); err == nil {
			rq.skipped.Inc()
			return
		} else if status.Code(err) != codes.NotFound {
			rq.failed.Inc()
			return
		}
	} else {
		missing, err := targetBackend.FindMissing(ctxWithTimeout, digest.NewSetBuilder(1).Add(blobDigest).Build())
		if err != nil {
			rq.failed.Inc()
			return
		}
		if missing.Empty() {
			rq.skipped.Inc()
			return
		}
	}

	value, err := sourceBackend.Get(ctxWithTimeout, blobDigest)
	if err != nil {
		rq.failed.Inc()
		return
	}
	if err := targetBackend.Put(ctxWithTimeout, blobDigest, value); err != nil {
		rq.failed.Inc()
		return
	}
	rq.copied.Inc()
}

// Run starts concurrency workers, which copy items until ctx is done.
func (rq *RepairQueue[T]) Run(ctx context.Context, concurrency int) {
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				entry, target, ok, changed := rq.take()
				if !ok {
					select {
					case <-ctx.Done():
						return
					case <-changed:
						continue
					}
				}
				rq.copyItem(ctx, entry.digest, entry.source, target)
				rq.release(entry.source, target)
				if ctx.Err() != nil {
					return
				}
			}
		}()
	}
	wg.Wait()
}

// NewRoutine returns a program.Routine that runs the queue's workers.
func (rq *RepairQueue[T]) NewRoutine(concurrency int) program.Routine {
	return func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		rq.Run(ctx, concurrency)
		return nil
	}
}
