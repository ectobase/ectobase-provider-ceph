// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// bindaddr, an LD_PRELOAD shim for tests: every IPv4 socket a process connects is
// first bound to a loopback address, so that a Ceph client on the test host looks
// like one of another host.
//
// A connection to the port $ECTOBASE_TEST_MON_PORT, a monitor's, is bound to
// $ECTOBASE_TEST_CLIENT_ADDR: librados states the address that the first monitor
// saw as its own, in all its connections (what krbd's ip= is). Every other one is
// bound to $ECTOBASE_TEST_BIND_ADDR, the address that the OSDs see it come from.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
#include <netinet/in.h>
#include <stdlib.h>
#include <sys/socket.h>

typedef int (*connect_fn)(int, const struct sockaddr *, socklen_t);

int connect(int fd, const struct sockaddr *addr, socklen_t len) {
	static connect_fn real;
	if (!real) {
		real = (connect_fn)dlsym(RTLD_NEXT, "connect");
	}
	if (addr && addr->sa_family == AF_INET) {
		const char *mon = getenv("ECTOBASE_TEST_MON_PORT");
		const struct sockaddr_in *to = (const struct sockaddr_in *)addr;
		const char *src = getenv(mon && ntohs(to->sin_port) == atoi(mon) ? "ECTOBASE_TEST_CLIENT_ADDR" : "ECTOBASE_TEST_BIND_ADDR");
		struct sockaddr_in b = {0};
		b.sin_family = AF_INET;
		if (src && inet_pton(AF_INET, src, &b.sin_addr) == 1) {
			// A socket bound already keeps its address (EINVAL).
			(void)bind(fd, (const struct sockaddr *)&b, sizeof b);
		}
	}
	return real(fd, addr, len);
}
