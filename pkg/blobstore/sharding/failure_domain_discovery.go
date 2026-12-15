package sharding

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	failuredomain_pb "github.com/buildbarn/bb-storage/pkg/proto/failuredomain"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/protobuf/types/known/emptypb"
)

// FailureDomainRefreshInterval is how often a client asks the shards
// for their failure domains after the first time.
const FailureDomainRefreshInterval = time.Minute

// expectedShareSampleSize is how many fixed hashes are placed to
// estimate each shard's share of items.
const expectedShareSampleSize = 10000

var (
	failureDomainDiscoveryPrometheusMetrics sync.Once

	failureDomainDiscoveryDomain = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_failure_domain",
			Help:      "1 for each shard's known failure domain.",
		},
		[]string{"storage_type", "backend", "failure_domain"},
	)
	failureDomainDiscoveryUnknown = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_failure_domain_unknown",
			Help:      "1 while neither the shard nor any peer has reported the shard's failure domain.",
		},
		[]string{"storage_type", "backend"},
	)
	failureDomainDiscoveryExpectedShare = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "sharding_expected_share",
			Help:      "The share of items for which the shard is one of the two homes, from a fixed sample of hashes.",
		},
		[]string{"storage_type", "backend"},
	)
)

// FailureDomainSource reports a shard's failure domain, and the
// failure domains the shard has heard from its peers.
type FailureDomainSource interface {
	GetFailureDomains(ctx context.Context) (own string, peers map[string]string, err error)
}

type fixedFailureDomainSource struct {
	name string
}

// NewFixedFailureDomainSource creates a FailureDomainSource that always
// reports the same failure domain, for tests and for deployments that
// know their shards' domains in advance.
func NewFixedFailureDomainSource(name string) FailureDomainSource {
	return fixedFailureDomainSource{name: name}
}

func (s fixedFailureDomainSource) GetFailureDomains(ctx context.Context) (string, map[string]string, error) {
	return s.name, nil, nil
}

type grpcFailureDomainSource struct {
	client failuredomain_pb.FailureDomainClient
}

// NewGRPCFailureDomainSource creates a FailureDomainSource that asks a
// storage server through its FailureDomain service.
func NewGRPCFailureDomainSource(client failuredomain_pb.FailureDomainClient) FailureDomainSource {
	return grpcFailureDomainSource{client: client}
}

func (s grpcFailureDomainSource) GetFailureDomains(ctx context.Context) (string, map[string]string, error) {
	response, err := s.client.GetFailureDomains(ctx, &emptypb.Empty{})
	if err != nil {
		return "", nil, err
	}
	return response.FailureDomain, response.PeerFailureDomains, nil
}

// FailureDomainDiscovery learns the failure domain of every shard of a
// replicated sharding blob access and gives them to its
// ReplicaSelector.
//
// It asks every shard at once when it starts, then once every
// FailureDomainRefreshInterval. A shard's own answer wins. A shard that
// answered before keeps the domain it reported last. For a shard that
// has never answered, the domain its peers report is used, so that a
// client starting while a shard is down still places items exactly as
// clients that started earlier. A shard nobody reports is a failure
// domain of its own.
type FailureDomainDiscovery struct {
	keys     []string
	sources  []FailureDomainSource
	selector ReplicaSelector
	clock    clock.Clock
	timeout  time.Duration
	ready    chan struct{}

	storageTypeName string
	lastOwn         []string
	reported        []string
}

// NewFailureDomainDiscovery creates a FailureDomainDiscovery. keys and
// sources are in the order of the shards passed to the selector; a nil
// source means the shard's domain has no source. timeout bounds each
// call to a source.
func NewFailureDomainDiscovery(keys []string, sources []FailureDomainSource, selector ReplicaSelector, clock clock.Clock, timeout time.Duration, storageTypeName string) *FailureDomainDiscovery {
	failureDomainDiscoveryPrometheusMetrics.Do(func() {
		prometheus.MustRegister(failureDomainDiscoveryDomain)
		prometheus.MustRegister(failureDomainDiscoveryUnknown)
		prometheus.MustRegister(failureDomainDiscoveryExpectedShare)
	})
	return &FailureDomainDiscovery{
		keys:            keys,
		sources:         sources,
		selector:        selector,
		clock:           clock,
		timeout:         timeout,
		ready:           make(chan struct{}),
		storageTypeName: storageTypeName,
		lastOwn:         make([]string, len(keys)),
		reported:        make([]string, len(keys)),
	}
}

// Run asks every shard at once and marks the discovery ready, then
// asks again every FailureDomainRefreshInterval until the context is
// cancelled. It can be passed to program.Group.Go().
func (d *FailureDomainDiscovery) Run(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
	d.Refresh(ctx)
	close(d.ready)
	for {
		timer, timerChannel := d.clock.NewTimer(FailureDomainRefreshInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timerChannel:
			d.Refresh(ctx)
		}
	}
}

// WaitReady blocks until the first round of questions has ended, or
// the context is cancelled.
func (d *FailureDomainDiscovery) WaitReady(ctx context.Context) error {
	select {
	case <-d.ready:
		return nil
	case <-ctx.Done():
		return util.StatusFromContext(ctx)
	}
}

type failureDomainAnswer struct {
	own   string
	peers map[string]string
	err   error
}

// Refresh asks every shard's source at once, merges the answers and
// updates the selector.
func (d *FailureDomainDiscovery) Refresh(ctx context.Context) {
	answers := make([]failureDomainAnswer, len(d.sources))
	var wg sync.WaitGroup
	for index, source := range d.sources {
		if source == nil {
			answers[index].err = errNoSource
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctxWithTimeout, cancel := d.clock.NewContextWithTimeout(ctx, d.timeout)
			defer cancel()
			own, peers, err := source.GetFailureDomains(ctxWithTimeout)
			answers[index] = failureDomainAnswer{own: own, peers: peers, err: err}
		}()
	}
	wg.Wait()
	d.merge(answers)
}

var errNoSource = errors.New("shard has no failure domain source")

func (d *FailureDomainDiscovery) merge(answers []failureDomainAnswer) {
	// Count what the peers report for every shard.
	peerReports := make([]map[string]int, len(d.keys))
	indexByKey := make(map[string]int, len(d.keys))
	for index, key := range d.keys {
		indexByKey[key] = index
	}
	for _, answer := range answers {
		if answer.err != nil {
			continue
		}
		for key, domain := range answer.peers {
			if index, ok := indexByKey[key]; ok && domain != "" {
				if peerReports[index] == nil {
					peerReports[index] = map[string]int{}
				}
				peerReports[index][domain]++
			}
		}
	}

	domains := make([]string, len(d.keys))
	for index, answer := range answers {
		if answer.err == nil && answer.own != "" {
			d.lastOwn[index] = answer.own
		}
		switch {
		case d.lastOwn[index] != "":
			domains[index] = d.lastOwn[index]
		case len(peerReports[index]) > 0:
			domains[index] = mostReported(peerReports[index])
		}
	}
	d.selector.SetFailureDomains(domains)
	d.updateMetrics(domains)
}

// mostReported returns the domain most peers report, breaking ties by
// name so that every client picks the same.
func mostReported(reports map[string]int) string {
	names := make([]string, 0, len(reports))
	for name := range reports {
		names = append(names, name)
	}
	sort.Strings(names)
	best := names[0]
	for _, name := range names[1:] {
		if reports[name] > reports[best] {
			best = name
		}
	}
	return best
}

func (d *FailureDomainDiscovery) updateMetrics(domains []string) {
	for index, key := range d.keys {
		if d.reported[index] != domains[index] {
			if d.reported[index] != "" {
				failureDomainDiscoveryDomain.DeleteLabelValues(d.storageTypeName, key, d.reported[index])
			}
			if domains[index] != "" {
				failureDomainDiscoveryDomain.WithLabelValues(d.storageTypeName, key, domains[index]).Set(1)
			}
			d.reported[index] = domains[index]
		}
		if domains[index] == "" {
			failureDomainDiscoveryUnknown.WithLabelValues(d.storageTypeName, key).Set(1)
		} else {
			failureDomainDiscoveryUnknown.WithLabelValues(d.storageTypeName, key).Set(0)
		}
	}
	shares := ExpectedShares(d.selector, len(d.keys))
	for index, key := range d.keys {
		failureDomainDiscoveryExpectedShare.WithLabelValues(d.storageTypeName, key).Set(shares[index])
	}
}

// ExpectedShares estimates the share of items each shard is a home
// for, by placing a fixed sample of hashes.
func ExpectedShares(selector ReplicaSelector, shardCount int) []float64 {
	counts := make([]int, shardCount)
	for i := 0; i < expectedShareSampleSize; i++ {
		first, second := selector.GetHomes(splitmix64(uint64(i)))
		counts[first]++
		counts[second]++
	}
	shares := make([]float64, shardCount)
	for index, count := range counts {
		shares[index] = float64(count) / expectedShareSampleSize
	}
	return shares
}

type readyWaitingBlobAccess[T any] struct {
	blobstore.BlobAccess[T]
	discovery *FailureDomainDiscovery
}

// NewReadyWaitingBlobAccess wraps a BlobAccess so that calls wait for a
// FailureDomainDiscovery's first round of questions, which ends within
// its timeout. Waiting avoids placing copies on a guess.
func NewReadyWaitingBlobAccess[T any](base blobstore.BlobAccess[T], discovery *FailureDomainDiscovery) blobstore.BlobAccess[T] {
	return &readyWaitingBlobAccess[T]{BlobAccess: base, discovery: discovery}
}

func (ba *readyWaitingBlobAccess[T]) Get(ctx context.Context, blobDigest digest.Digest) (T, error) {
	if err := ba.discovery.WaitReady(ctx); err != nil {
		var zero T
		return zero, err
	}
	return ba.BlobAccess.Get(ctx, blobDigest)
}

func (ba *readyWaitingBlobAccess[T]) Put(ctx context.Context, blobDigest digest.Digest, value T) error {
	if err := ba.discovery.WaitReady(ctx); err != nil {
		return err
	}
	return ba.BlobAccess.Put(ctx, blobDigest, value)
}

func (ba *readyWaitingBlobAccess[T]) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	if err := ba.discovery.WaitReady(ctx); err != nil {
		return digest.EmptySet, err
	}
	return ba.BlobAccess.FindMissing(ctx, digests)
}

func (ba *readyWaitingBlobAccess[T]) Prefetch(ctx context.Context, digests digest.Set) error {
	if err := ba.discovery.WaitReady(ctx); err != nil {
		return err
	}
	return ba.BlobAccess.Prefetch(ctx, digests)
}

func (ba *readyWaitingBlobAccess[T]) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	return ba.BlobAccess.GetCapabilities(ctx, instanceName)
}
