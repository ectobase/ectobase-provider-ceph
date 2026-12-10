// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// bindaddr, an LD_PRELOAD shim for tests: every IPv4 socket a process
// connects is first bound to the address in $ECTOBASE_TEST_BIND_ADDR, so
// that a Ceph client on the test host reaches the cluster on 127.0.0.1 from
// another loopback address (127.0.0.2) the way a client of another host
// would: the monitors and OSDs see, and blocklist, that address.
// librados has no option for its source address: ms_bind_before_connect
// binds to the address the first monitor saw, which is 127.0.0.1.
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
	const char *src = getenv("ECTOBASE_TEST_BIND_ADDR");
	if (src && addr && addr->sa_family == AF_INET) {
		struct sockaddr_in b = {0};
		b.sin_family = AF_INET;
		if (inet_pton(AF_INET, src, &b.sin_addr) == 1) {
			// A socket bound already keeps its address (EINVAL).
			(void)bind(fd, (const struct sockaddr *)&b, sizeof b);
		}
	}
	return real(fd, addr, len);
}
