// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package grant holds the ERI grant helpers both tiers use, as core's fakes
// do: the wire mode as a subject.Mode, and request equality apart from the
// mode.
package grant

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// Mode maps a wire grant mode to a subject.Mode. Only ACTIVE and
// MIGRATION_TARGET are allowed; anything else is InvalidArgument.
func Mode(m corev1alpha1.GrantMode) (subject.Mode, error) {
	switch m {
	case corev1alpha1.GrantMode_GRANT_MODE_ACTIVE:
		return subject.Active, nil
	case corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET:
		return subject.MigrationTarget, nil
	default:
		return 0, status.Errorf(codes.InvalidArgument, "grant mode %v is not allowed", m)
	}
}

// Same reports whether two acquire requests of one holder are equal apart
// from their mode: the tracker checks the mode, and a promoted holder is
// re-acquired in either (ERI spec §7.4).
func Same(a, b proto.Message) bool {
	a, b = proto.Clone(a), proto.Clone(b)
	for _, m := range []proto.Message{a, b} {
		r := m.ProtoReflect()
		if fd := r.Descriptor().Fields().ByName("mode"); fd != nil {
			r.Clear(fd)
		}
	}
	return proto.Equal(a, b)
}
