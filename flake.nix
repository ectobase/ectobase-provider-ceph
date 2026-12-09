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
      in
      {
        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            golangci-lint
            gnumake
            git
            pkg-config
            ceph # ceph, rbd, rados CLIs
            qemu # qemu-img, qemu-io, qemu-storage-daemon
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
