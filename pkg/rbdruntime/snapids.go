// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

/*
#cgo LDFLAGS: -lrados
#include <errno.h>
#include <stdlib.h>
#include <rados/librados.h>

// remove_snap_ids removes the n self-managed snapshot ids at once: the
// monitors fold removals that arrive together into one OSD map, where one
// at a time each waits for its own (about a second each).
static void remove_snap_ids(rados_ioctx_t io, uint64_t *ids, int *rets, int n) {
	rados_completion_t *cs = calloc(n, sizeof(rados_completion_t));
	if (cs == NULL) {
		for (int i = 0; i < n; i++) rets[i] = -ENOMEM;
		return;
	}
	for (int i = 0; i < n; i++) {
		rets[i] = rados_aio_create_completion2(NULL, NULL, &cs[i]);
		if (rets[i] < 0) {
			cs[i] = NULL;
			continue;
		}
		rados_aio_ioctx_selfmanaged_snap_remove(io, ids[i], cs[i]);
	}
	for (int i = 0; i < n; i++) {
		if (cs[i] == NULL) continue;
		rados_aio_wait_for_complete(cs[i]);
		rets[i] = rados_aio_get_return_value(cs[i]);
		rados_aio_release(cs[i]);
	}
	free(cs);
}
*/
import "C"

import (
	"fmt"
	"syscall"
	"unsafe"

	"github.com/ceph/go-ceph/rados"
)

// removeSnapIDs removes the pool's self-managed snapshot ids, all at once,
// and returns each removal's return code: 0, or a negative errno (-ENOENT
// for an id never allocated). The OSDs trim the ids' clones in the
// background.
func removeSnapIDs(ioctx *rados.IOContext, ids []uint64) []int {
	if len(ids) == 0 {
		return nil
	}
	cids := make([]C.uint64_t, len(ids))
	for i, id := range ids {
		cids[i] = C.uint64_t(id)
	}
	rets := make([]C.int, len(ids))
	C.remove_snap_ids(C.rados_ioctx_t(ioctx.Pointer()), (*C.uint64_t)(unsafe.Pointer(&cids[0])), (*C.int)(unsafe.Pointer(&rets[0])), C.int(len(ids)))
	out := make([]int, len(ids))
	for i, r := range rets {
		out[i] = int(r)
	}
	return out
}

// createSnapID allocates a self-managed snapshot id of the pool, as a
// tenant can (the tests' attack).
func createSnapID(ioctx *rados.IOContext) (uint64, int) {
	var id C.uint64_t
	ret := C.rados_ioctx_selfmanaged_snap_create(C.rados_ioctx_t(ioctx.Pointer()), &id)
	return uint64(id), int(ret)
}

// errnoError is a negative errno a librados call returned, carried as
// go-ceph's errors carry theirs (ErrorCode), so errno reads it.
type errnoError int

func (e errnoError) Error() string  { return fmt.Sprintf("%v (errno %d)", syscall.Errno(-e), -int(e)) }
func (e errnoError) ErrorCode() int { return int(e) }
