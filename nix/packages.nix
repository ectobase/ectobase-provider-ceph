# The binaries and their images (dockerTools). rev tags the images.
{ pkgs, rev }:
let
  lib = pkgs.lib;
  ceph = pkgs.ceph;
  goModule = args: pkgs.buildGoModule ({
    version = rev;
    src = lib.cleanSource ../.;
    vendorHash = lib.fileContents ./vendor-hash;
    # One name at every revision: the modules are fetched again only when
    # go.mod or go.sum change.
    overrideModAttrs = _: { name = "ectobase-provider-ceph-go-modules"; };
    ldflags = [ "-s" "-w" ];
    # make test runs the tests (Docker, the Ceph test image).
    doCheck = false;
  } // args);
  # The registry shows them, and links the image to its repository.
  labels = {
    "org.opencontainers.image.source" = "https://github.com/ectobase/ectobase-provider-ceph";
    "org.opencontainers.image.revision" = rev;
  };
  # go-ceph links librados and librbd through cgo.
  volumeprovider = goModule {
    pname = "ectobase-ceph-volumeprovider";
    subPackages = [ "cmd/ectobase-ceph-volumeprovider" ];
    tags = [ "tentacle" ];
    buildInputs = [ ceph.dev ceph.lib ];
  };
  # qemu-img with the rbd driver.
  qemuImg = pkgs.qemu-utils.override { cephSupport = true; inherit ceph; };
  # krbd through sysfs: no go-ceph, a static binary.
  volumeplugin = goModule {
    pname = "ectobase-ceph-volumeplugin";
    subPackages = [ "cmd/ectobase-ceph-volumeplugin" ];
    env.CGO_ENABLED = "0";
  };
in
{
  ectobase-ceph-volumeprovider = volumeprovider;
  ectobase-ceph-volumeplugin = volumeplugin;
  # On PATH: the binary (the chart's exec probes), and qemu-img with the
  # rbd driver and prlimit, the defaults of --qemu-img and --prlimit.
  # qemu-utils (the tools only) with ceph: qemu_full's closure made the
  # image 3.1 GB. Its ceph is the binary's, linked by go-ceph anyway.
  image-ectobase-ceph-volumeprovider = pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/ectobase/ectobase-ceph-volumeprovider";
    tag = rev;
    contents = [ pkgs.cacert ];
    config = {
      Entrypoint = [ "${volumeprovider}/bin/ectobase-ceph-volumeprovider" ];
      User = "65532:65532";
      Labels = labels;
      Env = [
        "PATH=${lib.makeBinPath [ volumeprovider qemuImg pkgs.util-linux.bin ]}"
        "SSL_CERT_FILE=/etc/ssl/certs/ca-bundle.crt"
      ];
    };
  };
  # The chart's init container loads rbd (files/load-modules.sh) with a
  # static sh (busybox) and modprobe (kmod), copied to /opt/ectobase/bin,
  # outside /nix/store: on NixOS hosts the host's /nix/store is mounted
  # over the image's, for the module tree's symlinks into it. Root:
  # mapping needs CAP_SYS_ADMIN.
  image-ectobase-ceph-volumeplugin = pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/ectobase/ectobase-ceph-volumeplugin";
    tag = rev;
    extraCommands = ''
      mkdir -p opt/ectobase/bin
      cp ${pkgs.pkgsStatic.busybox}/bin/busybox opt/ectobase/bin/sh
      cp ${pkgs.pkgsStatic.kmod}/bin/kmod opt/ectobase/bin/kmod
      ln -s kmod opt/ectobase/bin/modprobe
    '';
    config = {
      Entrypoint = [ "${volumeplugin}/bin/ectobase-ceph-volumeplugin" ];
      User = "0:0";
      Labels = labels;
      # The binary by name too: the chart's exec probes.
      Env = [ "PATH=/opt/ectobase/bin:${volumeplugin}/bin" ];
    };
  };
}
