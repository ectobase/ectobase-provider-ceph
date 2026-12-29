// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// The reasons a host is not Ready for (HostReadiness.ready_reason).
const (
	ReasonProviderUnavailable  = "ProviderUnavailable"
	ReasonFenceObligationLimit = "FenceObligationLimit"
	ReasonClientAddresses      = "ClientAddresses"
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
	o   *obligations
	err error
	// addresses is why clients can have no address (clientRange), if so.
	addresses error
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
// fence record cannot be read), while its monitors are not of one address family,
// or while its cell is at the limit of its fence obligations
// (limit.go); with the pool's fence integrity and its open incidents. Central
// names no cell for its hosts, so only a cell's own call (cell_uid) tells of the
// limit. The message of a Ready host has the number of the cell's obligations,
// or the cluster's for central, and that of the blocks of former clients.
// The backend is asked anew by every call: a host is never reported Ready
// from what was true before.
func (r *Runtime) AssessHosts(ctx context.Context, req *volumeruntimev1alpha1.AssessHostsRequest) (*volumeruntimev1alpha1.AssessHostsResponse, error) {
	_, end, err := r.calls.enter(ctx)
	if err != nil {
		return nil, err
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
		// the host does (fence.go).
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
		} else if a.addresses != nil {
			out.Ready, out.ReadyReason, out.Message = false, ReasonClientAddresses, status.Convert(a.addresses).Message()
			if cell != "" {
				out.Message = "the storage cluster is not set up so that hosts can use it"
			}
		} else if cell != "" && outstanding >= r.cfg.FenceObligationLimit {
			out.Ready, out.ReadyReason = false, ReasonFenceObligationLimit
			out.Message = limitMessage(outstanding, r.cfg.FenceObligationLimit)
		} else if out.Message == "" {
			var notes []string
			if outstanding > 0 {
				note := fmt.Sprintf("%d fence obligations are outstanding", outstanding)
				if cell != "" {
					note += fmt.Sprintf(" for the cell, of at most %d", r.cfg.FenceObligationLimit)
				}
				notes = append(notes, note)
			}
			if n := a.integrity.ClientBlocks; n > 0 {
				notes = append(notes, fmt.Sprintf("the storage cluster keeps %d blocks of former clients", n))
			}
			out.Message = strings.Join(notes, "; ")
		}
		resp.Hosts = append(resp.Hosts, out)
	}
	return resp, nil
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
	_, end, err := r.calls.enter(context.Background())
	if err != nil {
		a.err, a.integrity = err, s.last
		close(a.done)
		return a
	}
	s.inflight = a
	go func() {
		defer end()
		var o *obligations
		var err error
		o, a.addresses, err = r.readForAssessment()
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

func (r *Runtime) readForAssessment() (o *obligations, addresses, err error) {
	st, err := r.cluster.quorumStatus()
	if err != nil {
		return nil, nil, err
	}
	_, addresses = r.cluster.clientRangeOf(st)
	if o, err = r.readFenceRecord(); err != nil {
		r.recoverFrom(err)
	}
	return o, addresses, err
}
