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
  # go-ceph links librados and librbd through cgo.
  volumepoollet = goModule {
    pname = "ectobase-ceph-volumepoollet";
    subPackages = [ "cmd/ectobase-ceph-volumepoollet" ];
    tags = [ "tentacle" ];
    buildInputs = [ ceph.dev ceph.lib ];
  };
  # krbd through sysfs: no go-ceph, a static binary.
  volumenode = goModule {
    pname = "ectobase-ceph-volumenode";
    subPackages = [ "cmd/ectobase-ceph-volumenode" ];
    env.CGO_ENABLED = "0";
  };
in
{
  ectobase-ceph-volumepoollet = volumepoollet;
  ectobase-ceph-volumenode = volumenode;
  # qemu-img with the rbd driver (qemu_full) and prlimit on PATH: the
  # defaults of --qemu-img and --prlimit.
  image-ectobase-ceph-volumepoollet = pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/ectobase/ectobase-ceph-volumepoollet";
    tag = rev;
    contents = [ pkgs.cacert ];
    config = {
      Entrypoint = [ "${volumepoollet}/bin/ectobase-ceph-volumepoollet" ];
      User = "65532:65532";
      Env = [
        "PATH=${lib.makeBinPath [ pkgs.qemu_full pkgs.util-linux.bin ]}"
        "SSL_CERT_FILE=/etc/ssl/certs/ca-bundle.crt"
      ];
    };
  };
  # kmod: the DaemonSet's init container loads rbd. Root: mapping needs
  # CAP_SYS_ADMIN.
  image-ectobase-ceph-volumenode = pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/ectobase/ectobase-ceph-volumenode";
    tag = rev;
    contents = [ pkgs.kmod ];
    config = {
      Entrypoint = [ "${volumenode}/bin/ectobase-ceph-volumenode" ];
      User = "0:0";
    };
  };
}
