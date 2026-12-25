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
static _Atomic unsigned char monitors[65536]; // by port

static void set_source(in_addr_t ip) { atomic_store(&source, ip); }
static void add_monitor(unsigned short port) { atomic_store(&monitors[port], 1); }

// librados calls this one in place of the C library's. Every client of the process
// does, so a connection to an OSD, or to anything else, is left alone: another client
// may make one while source is set, and its caps hold for 127.0.0.1 only.
int connect(int fd, const struct sockaddr *addr, socklen_t len) {
	static _Atomic(connect_fn) real;
	connect_fn next = atomic_load(&real);
	if (!next) {
		next = (connect_fn)dlsym(RTLD_NEXT, "connect");
		atomic_store(&real, next);
	}
	in_addr_t src = atomic_load(&source);
	if (src && addr && addr->sa_family == AF_INET &&
	    atomic_load(&monitors[ntohs(((const struct sockaddr_in *)addr)->sin_port)])) {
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
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/ceph/go-ceph/rados"
)

// from orders the connections that state an address of their own.
var from sync.Mutex

// monPort finds the ports in a mon_host: "[v2:127.0.0.1:33300]".
var monPort = regexp.MustCompile(`:(\d+)(?:[/\],]|$)`)

// ConnectWith returns a connection with an attachment's credential,
// <user>:<key>:<address>. Shut it down.
//
// It states the address, as a kernel client does that is mapped with ip=. librados
// has no option for that: it states what the first monitor sees it connect from. So
// that connection is bound to the address, which has to be a loopback one: the
// provider under test needs --client-range=127.64.0.0/10, say. Later ones are
// not, nor those to an OSD, so the OSDs see 127.0.0.1.
func (c *Cluster) ConnectWith(credential string) (*rados.Conn, error) {
	p := strings.SplitN(credential, ":", 3)
	if len(p) != 3 {
		return nil, fmt.Errorf("the credential is not <user>:<key>:<address>")
	}
	ip, err := netip.ParseAddr(p[2])
	if err != nil || !ip.Is4() || !ip.IsLoopback() {
		return nil, fmt.Errorf("the credential's address %q is no IPv4 loopback address (%v)", p[2], err)
	}
	for _, m := range monPort.FindAllStringSubmatch(c.MonHost, -1) {
		port, err := strconv.ParseUint(m[1], 10, 16)
		if err != nil {
			return nil, fmt.Errorf("mon_host %q: %w", c.MonHost, err)
		}
		C.add_monitor(C.ushort(port))
	}
	from.Lock()
	defer from.Unlock()
	C.set_source(C.in_addr_t(binary.NativeEndian.Uint32(ip.AsSlice())))
	defer C.set_source(0)
	return c.ConnectAs(p[0], p[1])
}
