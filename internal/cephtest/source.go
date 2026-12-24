// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cephtest

/*
#cgo LDFLAGS: -rdynamic -ldl
#define _GNU_SOURCE
#include <dlfcn.h>
#include <netinet/in.h>
#include <stdatomic.h>
#include <sys/socket.h>

typedef int (*connect_fn)(int, const struct sockaddr *, socklen_t);

static _Atomic in_addr_t source;

static void set_source(in_addr_t ip) { atomic_store(&source, ip); }

// librados calls this one in place of the C library's.
int connect(int fd, const struct sockaddr *addr, socklen_t len) {
	static _Atomic(connect_fn) real;
	connect_fn next = atomic_load(&real);
	if (!next) {
		next = (connect_fn)dlsym(RTLD_NEXT, "connect");
		atomic_store(&real, next);
	}
	in_addr_t src = atomic_load(&source);
	if (src && addr && addr->sa_family == AF_INET) {
		struct sockaddr_in b = {.sin_family = AF_INET, .sin_addr.s_addr = src};
		(void)bind(fd, (const struct sockaddr *)&b, sizeof b);
	}
	return next(fd, addr, len);
}
*/
import "C"

import (
	"encoding/binary"
	"fmt"
	"net/netip"
	"strings"
	"sync"

	"github.com/ceph/go-ceph/rados"
)

// from orders the connections that state an address of their own.
var from sync.Mutex

// ConnectWith returns a connection with an attachment's credential,
// <user>:<key>:<address>. Shut it down.
//
// It states the address, as a kernel client does that is mapped with ip=. librados
// has no option for that: it states what the first monitor sees it connect from. So
// that connection is bound to the address, which has to be a loopback one: the
// provider under test needs --client-range=127.64.0.0/10, say. Later ones are
// not, so the OSDs see 127.0.0.1.
func (c *Cluster) ConnectWith(credential string) (*rados.Conn, error) {
	p := strings.SplitN(credential, ":", 3)
	if len(p) != 3 {
		return nil, fmt.Errorf("the credential is not <user>:<key>:<address>")
	}
	ip, err := netip.ParseAddr(p[2])
	if err != nil || !ip.Is4() || !ip.IsLoopback() {
		return nil, fmt.Errorf("the credential's address %q is no IPv4 loopback address (%v)", p[2], err)
	}
	from.Lock()
	defer from.Unlock()
	C.set_source(C.in_addr_t(binary.NativeEndian.Uint32(ip.AsSlice())))
	defer C.set_source(0)
	return c.ConnectAs(p[0], p[1])
}
