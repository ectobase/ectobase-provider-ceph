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
	Help: "Data-integrity incidents: an OSD blocklist entry of a standing fence obligation was found missing or shortened, so a fenced client may have written. By kind (missing, shortened) and whether it was reinstalled.",
}, []string{"kind", "reinstalled"})

func init() { ctrlmetrics.Registry.MustRegister(fenceIncidents) }

// incidentEventReason is the reason of an incident's event.
const incidentEventReason = "FenceEntryLost"

// incidentReporter returns what reports a fence incident: the metric, and
// a Warning event in central about the pool's VolumePool (in the default
// namespace, as the VolumePool is cluster-scoped). The events stop with
// ctx.
func incidentReporter(ctx context.Context, cfg *rest.Config, pool string) (func(rbdruntime.FenceIncident), error) {
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	b := events.NewBroadcaster(&events.EventSinkImpl{Interface: cs.EventsV1()})
	if err := b.StartRecordingToSinkWithContext(ctx); err != nil {
		return nil, err
	}
	rec := b.NewRecorder(scheme.Scheme, "ectobase-ceph-volumeprovider")
	ref := &corev1.ObjectReference{APIVersion: storagev1alpha1.SchemeGroupVersion.String(), Kind: "VolumePool", Name: pool}
	return func(i rbdruntime.FenceIncident) {
		countIncident(i)
		rec.Eventf(ref, nil, corev1.EventTypeWarning, incidentEventReason, "AuditFence", "%s", eventNote(i.Message()))
	}, nil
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
