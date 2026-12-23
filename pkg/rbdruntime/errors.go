// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// grpcError returns access refused for an integrity incident
// (errAccessRefused) as INTEGRITY_INCIDENT; a fence obligation not kept
// (errFenceNotKept) as UNSUPPORTED; err as is when it carries a gRPC status
// (an ERI or validation error); and as Unavailable otherwise: a Ceph
// failure the caller retries. An error that says the provider's connection
// is blocklisted replaces the connection first, so the retry can succeed.
func (r *Runtime) grpcError(err error) error {
	if err == nil {
		return nil
	}
	r.recoverFrom(err)
	if errors.Is(err, errAccessRefused) {
		return refuse(eristatus.ReasonIntegrityIncident, "%v", err)
	}
	if errors.Is(err, errFenceNotKept) {
		// Not transient: core reports the Fence Failed, and recovery
		// waits, rather than retry it unseen.
		return eristatus.Unsupported("%v", err)
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

// recoverFrom replaces the provider's connection when err is a blocklisted
// connection's.
func (r *Runtime) recoverFrom(err error) {
	if !isBlocklisted(err) {
		return
	}
	if _, rerr := r.cluster.recover(); rerr != nil {
		r.log.Error("replacing the blocklisted connection", "error", rerr)
	}
}
