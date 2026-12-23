// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// The reasons a host is not Ready for (HostReadiness.ready_reason).
const (
	ReasonProviderUnavailable  = "ProviderUnavailable"
	ReasonOutstandingHostFence = "OutstandingHostFence"
	ReasonFenceObligationLimit = "FenceObligationLimit"
)

// assessTimeout bounds one AssessHosts: within the 30 s core gives it, and
// the same whatever the number of hosts.
const assessTimeout = 10 * time.Second

// incidentScopeProvider is every incident's scope: Ceph's fence integrity
// is the pool's, whatever the host. An incident's volumes stay restricted
// by themselves (volumeintegrity.go), and concern no host.
const incidentScopeProvider = "Provider"

// assessment is what AssessHosts answers from: the cluster's fence record,
// or why it could not be read; and the pool's integrity, the last known
// one while the record cannot be read.
type assessment struct {
	o         *obligations
	err       error
	integrity FenceIntegrity
	done      chan struct{}
}

// assessor runs one assessment at a time: librados operations ignore their
// caller's deadline, and calls must not pile up while the cluster is
// unreachable.
type assessor struct {
	mu       sync.Mutex
	inflight *assessment
	last     FenceIntegrity
}

// AssessHosts reports the readiness of each host (design §4.26): not Ready
// while the cluster is unreachable (its monitors have no quorum, or the
// fence record cannot be read), while a host-wide fence stands on one of
// its addresses, or while its cell is at the limit of its fence obligations
// (limit.go); with the pool's fence integrity and its open incidents. Central
// names no cell for its hosts, so only a cell's own call (cell_uid) tells of the
// limit. The message of a Ready host has the number of the cell's obligations,
// or the cluster's for central.
// The backend is asked anew by every call: a host is never reported Ready
// from what was true before.
func (r *Runtime) AssessHosts(ctx context.Context, req *volumeruntimev1alpha1.AssessHostsRequest) (*volumeruntimev1alpha1.AssessHostsResponse, error) {
	_, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	a := r.assess()
	timer := time.NewTimer(assessTimeout)
	defer timer.Stop()
	select {
	case <-a.done:
	case <-timer.C:
		a = r.unassessed(errors.New("the Ceph cluster did not answer in time"))
	case <-ctx.Done():
		a = r.unassessed(ctx.Err())
	}
	cell := req.GetCellUid()
	outstanding := a.integrity.Obligations[cell]
	if cell == "" {
		outstanding = 0
		for _, n := range a.integrity.Obligations {
			outstanding += n
		}
	}
	resp := &volumeruntimev1alpha1.AssessHostsResponse{}
	for _, h := range req.GetHosts() {
		// ExclusionGuarantee: a Fence cuts a host's clients off, whatever
		// the host does (hostfence.go, fence.go).
		out := &corev1alpha1.HostReadiness{Host: h.GetHost(), Ready: true, ExclusionGuarantee: true, FenceIntegrityHealthy: a.integrity.Healthy}
		if !a.integrity.Healthy {
			out.Message = a.integrity.Message
		}
		for _, in := range a.integrity.Open {
			out.Incidents = append(out.Incidents, &corev1alpha1.ProviderIncident{Id: in.ID, Scope: incidentScopeProvider})
		}
		if a.integrity.Reason == ReasonFenceRecordLost {
			out.Incidents = append(out.Incidents, &corev1alpha1.ProviderIncident{Id: ReasonFenceRecordLost, Scope: incidentScopeProvider})
		}
		if a.err != nil {
			out.Ready, out.ReadyReason, out.Message = false, ReasonProviderUnavailable, a.err.Error()
			if cell != "" {
				// The text of Ceph's errors is not a cell's to read (answer).
				out.Message = "the storage cluster cannot be reached, or does not answer"
			}
		} else if key := a.o.fencedHost(hostRangesOf(h.GetAddresses())); key != "" {
			out.Ready, out.ReadyReason = false, ReasonOutstandingHostFence
			out.Message = "a host-wide fence stands on the host (" + key + "): an operator releases it on evidence (fence release)"
		} else if cell != "" && outstanding >= r.cfg.FenceObligationLimit {
			out.Ready, out.ReadyReason = false, ReasonFenceObligationLimit
			out.Message = limitMessage(outstanding, r.cfg.FenceObligationLimit)
		} else if out.Message == "" && outstanding > 0 {
			out.Message = fmt.Sprintf("%d fence obligations are outstanding", outstanding)
			if cell != "" {
				out.Message += fmt.Sprintf(" for the cell, of at most %d", r.cfg.FenceObligationLimit)
			}
		}
		resp.Hosts = append(resp.Hosts, out)
	}
	return resp, nil
}

// hostRangesOf are the single addresses of addrs, as networks. Unlike a
// credential's, one outside the storage networks counts: a fence on it
// stands on the host.
func hostRangesOf(addrs []string) []string {
	nets, _ := hostRanges(addrs, hostGuard{})
	return nets
}

// assess returns the running assessment, or starts one.
func (r *Runtime) assess() *assessment {
	s := &r.assessor
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inflight != nil {
		return s.inflight
	}
	a := &assessment{done: make(chan struct{})}
	_, end, ok := r.calls.enter(context.Background())
	if !ok {
		a.err, a.integrity = errClosed, s.last
		close(a.done)
		return a
	}
	s.inflight = a
	go func() {
		defer end()
		o, err := r.readForAssessment()
		s.mu.Lock()
		defer s.mu.Unlock()
		switch {
		case errors.Is(err, errRecordLost):
			// The cluster answers; which hosts are fenced is unknown.
			a.o, a.integrity = &obligations{}, lostIntegrity(err)
		case err != nil:
			a.err, a.integrity = err, s.last
		default:
			a.o, a.integrity = o, integrityOf(o, r.cfg.Pool)
		}
		if a.err == nil {
			s.last = a.integrity
		}
		s.inflight = nil
		close(a.done)
	}()
	return a
}

// unassessed is the assessment of a cluster that does not answer: err.
func (r *Runtime) unassessed(err error) *assessment {
	r.assessor.mu.Lock()
	defer r.assessor.mu.Unlock()
	return &assessment{err: err, integrity: r.assessor.last}
}

func (r *Runtime) readForAssessment() (*obligations, error) {
	if _, err := r.cluster.quorum(); err != nil {
		return nil, err
	}
	o, err := r.readFenceRecord()
	if err != nil {
		r.recoverFrom(err)
	}
	return o, err
}
