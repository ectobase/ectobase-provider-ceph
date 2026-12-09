// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package grant_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/grant"
)

func TestMode(t *testing.T) {
	if m, err := grant.Mode(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE); err != nil || m != subject.Active {
		t.Fatalf("Mode(ACTIVE) = %v, %v", m, err)
	}
	if m, err := grant.Mode(corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET); err != nil || m != subject.MigrationTarget {
		t.Fatalf("Mode(MIGRATION_TARGET) = %v, %v", m, err)
	}
	if _, err := grant.Mode(corev1alpha1.GrantMode_GRANT_MODE_UNSPECIFIED); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Mode(UNSPECIFIED) = %v, want InvalidArgument", err)
	}
}

func TestSame(t *testing.T) {
	a := &volumeruntimev1alpha1.PublishRequest{AttachmentId: "a", VolumeId: "v", Epoch: 2, Mode: corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET}
	b := &volumeruntimev1alpha1.PublishRequest{AttachmentId: "a", VolumeId: "v", Epoch: 2, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE}
	if !grant.Same(a, b) {
		t.Fatal("requests differing only in mode are not the same grant")
	}
	b.ReadOnly = true
	if grant.Same(a, b) {
		t.Fatal("requests differing in read_only are the same grant")
	}
	if a.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		t.Fatal("Same changed its argument")
	}
}
