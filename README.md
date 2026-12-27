<p align="center"><img src="docs/assets/logo.svg" alt="ectobase" width="240"></p>

# ectobase-provider-ceph

Persistent disks for the VMs of [ectobase](https://github.com/ectobase/ectobase), in a Ceph cluster. A disk outlives its VM and
its host. When a host is lost, Ceph cuts it off, and the VM starts elsewhere with the same disk.

**Documentation: [ceph.ectobase.dev](https://ceph.ectobase.dev)**

| You want to | Read |
|---|---|
| know whether it fits | [When to use it](https://ceph.ectobase.dev/#when-to-use-it) |
| install it | [Install](https://ceph.ectobase.dev/install/) |
| make a VM with a disk, or a disk larger | [Use](https://ceph.ectobase.dev/use/) |
| know what happens when a host is lost | [A lost host](https://ceph.ectobase.dev/operate/lost-host/) |
| find out why something waits | [When something is wrong](https://ceph.ectobase.dev/operate/troubleshoot/) |
| change it | [Contribute](https://ceph.ectobase.dev/contribute/) |

ectobase and this provider are prototypes. Nobody runs them in production yet.

## Build it

[Nix](https://nixos.org/download/) brings every tool, Ceph's libraries too. The tests start a small Ceph in Docker:

```sh
nix develop
make build lint test
nix run .#docs-serve   # the documentation, while you edit it
```

## License

[Apache-2.0](LICENSE)
