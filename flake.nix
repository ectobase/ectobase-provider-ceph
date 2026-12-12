# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
{
  description = "ectobase-provider-ceph development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { nixpkgs, flake-utils, ... }:
    # Ceph is Linux only.
    flake-utils.lib.eachSystem [ "x86_64-linux" "aarch64-linux" ] (system:
      let
        pkgs = import nixpkgs { inherit system; };
        ceph = pkgs.ceph;
        # qemu-img and qemu-storage-daemon need the rbd block driver. The
        # default qemu and qemu-utils are built with cephSupport = false;
        # qemu_full has it and is in the binary cache.
        qemu = pkgs.qemu_full;
        cephTestBootstrap = pkgs.writeShellApplication {
          name = "ceph-test-bootstrap";
          runtimeInputs = with pkgs; [ ceph coreutils gnugrep ];
          text = builtins.readFile ./hack/ceph-test/ceph-test-bootstrap.sh;
        };
        vmtest = import ./nix/vmtest { inherit pkgs; };
      in
      {
        # The NixOS VM tests (nix/vmtest); make test-vm runs the driver.
        checks.vm-krbd = vmtest.mkTest {
          name = "krbd";
          testScript = builtins.readFile ./nix/vmtest/gotests.py;
        };
        checks.vm-krbd-facts = vmtest.mkTest {
          name = "krbd-facts";
          hosts = [ "hostA" "hostB" ];
          testScript = builtins.readFile ./nix/vmtest/krbd-facts.py;
        };

        # The single-node Ceph cluster the tests run against (spec §6). Load
        # it with `make image`. /var/lib/ceph is a volume: BlueStore needs
        # O_DIRECT, which tmpfs lacks, and `docker run --rm` removes it.
        packages.ceph-test-image = pkgs.dockerTools.streamLayeredImage {
          name = "localhost/ectobase/ceph-test";
          tag = ceph.version;
          contents = with pkgs; [
            cephTestBootstrap
            ceph
            bashInteractive
            coreutils
            gnugrep
            dockerTools.fakeNss
          ];
          extraCommands = "mkdir -p tmp var/lib/ceph out && chmod 1777 tmp";
          config = {
            Entrypoint = [ "${cephTestBootstrap}/bin/ceph-test-bootstrap" ];
            Env = [ "PATH=/bin" "HOME=/tmp" "TMPDIR=/tmp" ];
            Volumes = { "/var/lib/ceph" = { }; };
          };
        };

        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            golangci-lint
            gnumake
            git
            pkg-config
            ceph # ceph, rbd, rados CLIs
            qemu # qemu-img, qemu-io, qemu-storage-daemon
            util-linux # prlimit: qemu-img runs under resource limits
            oras
            distribution # the `registry` binary the OCI tests run
            docker-client
          ];
          # go-ceph links librados and librbd through cgo.
          buildInputs = [ ceph.dev ceph.lib ];
          CGO_ENABLED = "1";
          CGO_CFLAGS = "-I${ceph.dev}/include";
          CGO_LDFLAGS = "-L${ceph.lib}/lib -Wl,-rpath,${ceph.lib}/lib";
        };
      });
}
