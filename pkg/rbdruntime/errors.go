// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// grpcError returns err as is when it carries a gRPC status (an ERI or
// validation error), and as Unavailable otherwise: a Ceph failure the caller
// retries.
func grpcError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}
