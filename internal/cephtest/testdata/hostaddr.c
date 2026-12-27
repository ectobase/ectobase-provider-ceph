// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// hostaddr, an LD_PRELOAD shim for the daemons of the test cluster (Options.Preload):
// a connection from 127.1.x.y is one from 10.0.x.y. Core's simulator gives its hosts
// addresses in 10.0.0.0/16, and a client on this machine cannot connect from one of
// them without root. So it connects from 127.1.x.y, and what the provider gives and
// blocks for the host's own address holds for it, as on a real network.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
#include <netinet/in.h>
#include <sys/socket.h>

int accept(int fd, struct sockaddr *addr, socklen_t *len) {
	static int (*real)(int, struct sockaddr *, socklen_t *);
	if (!real) {
		real = (int (*)(int, struct sockaddr *, socklen_t *))dlsym(RTLD_NEXT, "accept");
	}
	int got = real(fd, addr, len);
	if (got >= 0 && addr && addr->sa_family == AF_INET) {
		struct sockaddr_in *from = (struct sockaddr_in *)addr;
		in_addr_t ip = ntohl(from->sin_addr.s_addr);
		if (ip >> 16 == (127 << 8 | 1)) {
			from->sin_addr.s_addr = htonl(10u << 24 | (ip & 0xffff));
		}
	}
	return got;
}
