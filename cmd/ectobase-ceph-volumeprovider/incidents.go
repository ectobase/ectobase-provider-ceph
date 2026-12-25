// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// fenceIncidents counts the data-integrity incidents the fence audit finds
// (rbdruntime.FenceIncident), on the volumeprovider's metrics endpoint
// (--metrics-bind-address).
var fenceIncidents = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "ectobase_ceph_fence_incidents_total",
	Help: "Data-integrity incidents opened: an OSD blocklist entry of a standing fence obligation was found missing or shortened, so a fenced client may have written. By kind (missing, shortened) and whether it was listed until 2106 again when found.",
}, []string{"kind", "reinstalled"})

// fenceIntegrityHealthy is the pool's FenceIntegrityHealthy condition, 1
// or 0, after every audit; fenceOpenIncidents the open incidents behind
// it.
var (
	fenceIntegrityHealthy = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ectobase_ceph_fence_integrity_healthy",
		Help: "1 while no fence incident touching the pool's obligations is open and the cluster's fence record is readable; 0 until an operator acknowledges every one (fence acknowledge), which needs its entry listed until 2106 again, or re-establishes a lost record (fence reestablish-record). New access to the pool is refused while 0.",
	})
	// volumeIntegrityUnresolved counts the volumes an incident restricts:
	// it stays above 0 after the fence acknowledgement, until each volume
	// is resolved.
	volumeIntegrityUnresolved = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ectobase_ceph_volume_integrity_unresolved",
		Help: "Volumes of the cluster a fence incident implicates that no operator resolved (volume resolve-integrity): new access to each is refused on every host, whatever ectobase_ceph_fence_integrity_healthy says. A fence acknowledgement does not lower it.",
	})
	fenceOpenIncidents = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ectobase_ceph_fence_open_incidents",
		Help: "Open fence incidents touching the pool's obligations.",
	})
	// fenceObligations and fenceObligationLimit show how far each cell is from
	// its limit; the cluster's total is the sum over the cells.
	fenceObligations = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ectobase_ceph_fence_obligations",
		Help: "Outstanding fence obligations of the whole Ceph cluster, by the UID of the ComputeCell they count for (cell; empty: unknown), after every audit. Every provider of the cluster reports the same: take the max, not the sum, over providers.",
	}, []string{"cell"})
	// clientBlocks is no part of fenceObligations, and no limit holds for it.
	clientBlocks = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ectobase_ceph_client_blocks",
		Help: "Blocklist entries that cut off a former client of a disk, in the whole Ceph cluster, after every audit. Every disk of a lost or crashed host leaves one. It ends by itself about 3 to 4 ticket lifetimes later, unless something holds it (ectobase_ceph_fence_removal_held). Every provider of the cluster reports the same: take the max, not the sum, over providers.",
	})
	// removalHeld is 0 for a block that only waits for the secrets to turn over.
	removalHeld = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ectobase_ceph_fence_removal_held",
		Help: "Blocklist entries of the pool's former clients that cannot end by themselves, by reason, after every pass: osd (an OSD does not answer or refuses a new ticket; one that is down for good holds every entry of the cluster until it is purged), connection (an OSD has a connection of the client), option (osd_discard_disconnected_ops is off), ceph (older than 20.2.4, or the pass failed), user (the client's user can still write), operator (only fence release ends it). The provider's log says which OSD or client.",
	}, []string{"reason"})
	fenceObligationLimit = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ectobase_ceph_fence_obligation_limit",
		Help: "Outstanding fence obligations of one cell at which it gets no new authority, and its hosts are not Ready (--fence-obligation-limit).",
	})
)

func init() {
	ctrlmetrics.Registry.MustRegister(fenceIncidents, fenceIntegrityHealthy, fenceOpenIncidents, volumeIntegrityUnresolved, fenceObligations, fenceObligationLimit, clientBlocks, removalHeld)
	fenceIntegrityHealthy.Set(1)
}

// The reasons of the events.
const (
	// incidentEventReason: an audit opened an incident.
	incidentEventReason = "FenceEntryLost"
	// integrityEventReason: FenceIntegrityHealthy is False, after an
	// audit; repeated while it stays so.
	integrityEventReason = "FenceIntegrityUnhealthy"
)

// incidentReporter returns what reports fence incidents and the pool's
// FenceIntegrityHealthy condition: the metrics, and Warning events in
// central about the pool's VolumePool (in the default namespace, as the
// VolumePool is cluster-scoped). The condition is the record's (in Ceph),
// durable and shared by the cluster's providers: an event repeats it
// after each audit while it is False. The events stop with ctx.
func incidentReporter(ctx context.Context, cfg *rest.Config, pool string) (func(rbdruntime.FenceIncident), func(rbdruntime.FenceIntegrity), error) {
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	b := events.NewBroadcaster(&events.EventSinkImpl{Interface: cs.EventsV1()})
	if err := b.StartRecordingToSinkWithContext(ctx); err != nil {
		return nil, nil, err
	}
	rec := b.NewRecorder(scheme.Scheme, "ectobase-ceph-volumeprovider")
	ref := &corev1.ObjectReference{APIVersion: storagev1alpha1.SchemeGroupVersion.String(), Kind: "VolumePool", Name: pool}
	return func(i rbdruntime.FenceIncident) {
			countIncident(i)
			rec.Eventf(ref, nil, corev1.EventTypeWarning, incidentEventReason, "AuditFence", "%s", eventNote(i.Message()))
		}, func(fi rbdruntime.FenceIntegrity) {
			setIntegrity(fi)
			if !fi.Healthy {
				rec.Eventf(ref, nil, corev1.EventTypeWarning, integrityEventReason, "AuditFence", "%s", eventNote("FenceIntegrityHealthy=False ("+fi.Reason+"): "+fi.Message))
			}
		}, nil
}

func setIntegrity(fi rbdruntime.FenceIntegrity) {
	if fi.Healthy {
		fenceIntegrityHealthy.Set(1)
	} else {
		fenceIntegrityHealthy.Set(0)
	}
	fenceOpenIncidents.Set(float64(len(fi.Open)))
	volumeIntegrityUnresolved.Set(float64(len(fi.Unresolved)))
	if fi.Obligations == nil {
		return // The record is lost: how many there are is unknown.
	}
	clientBlocks.Set(float64(fi.ClientBlocks))
	fenceObligations.Reset()
	for cell, n := range fi.Obligations {
		fenceObligations.WithLabelValues(cell).Set(float64(n))
	}
}

func setHeld(held map[string]int) {
	for reason, n := range held {
		removalHeld.WithLabelValues(reason).Set(float64(n))
	}
}

func countIncident(i rbdruntime.FenceIncident) {
	fenceIncidents.WithLabelValues(i.Kind, strconv.FormatBool(i.Reinstalled)).Inc()
}

// eventNote cuts a note to what an Event takes (1 kB).
func eventNote(s string) string {
	const limit = 1024
	if len(s) <= limit {
		return s
	}
	return s[:limit-3] + "..."
}
