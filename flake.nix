# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
{
  description = "ectobase-provider-ceph development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
    # Core, for the documentation and for what the tests share (lib). make bump-core moves it with go.mod.
    ectobase = {
      url = "github:ectobase/ectobase/2ef29413ecfbbe4d1338d5e2ce3fb913facd450f";
      inputs.nixpkgs.follows = "nixpkgs";
      inputs.flake-utils.follows = "flake-utils";
    };
  };

  outputs = { self, nixpkgs, flake-utils, ectobase, ... }:
    # Ceph is Linux only.
    flake-utils.lib.eachSystem [ "x86_64-linux" "aarch64-linux" ] (system:
      let
        pkgs = import nixpkgs { inherit system; };
        lib = pkgs.lib;
        ceph = pkgs.ceph;
        # qemu-img (qcow2 imports) needs the rbd block driver. The
        # default qemu and qemu-utils are built with cephSupport = false;
        # qemu_full has it and is in the binary cache.
        qemu = pkgs.qemu_full;
        cephTestBootstrap = pkgs.writeShellApplication {
          name = "ceph-test-bootstrap";
          runtimeInputs = with pkgs; [ ceph coreutils gnugrep ];
          text = builtins.readFile ./hack/ceph-test/ceph-test-bootstrap.sh;
        };
        vmtest = import ./nix/vmtest { inherit pkgs; inherit (ectobase.lib) vmtest; };
        k8sSchemas = pkgs.callPackage ./nix/k8s-schemas.nix { };
        # What core's simulator runs of Kubernetes (make test-simulator).
        simKubernetes = pkgs.runCommand "ectoctl-sim-kubernetes" { } ''
          mkdir $out
          ln -s ${pkgs.etcd}/bin/etcd ${pkgs.kubernetes}/bin/kube-{apiserver,controller-manager} $out
        '';
      in
      {
        # The tests with several machines (nix/vmtest). The targets test-vm* of the Makefile build what
        # they need and run them with vmtest.
        checks.vm-krbd = vmtest.mkTest {
          name = "krbd";
          testScript = builtins.readFile ./nix/vmtest/gotests.py;
        };
        # krbd on Linux 6.12, without aes256k keys: attachments with aes
        # keys (make test-vm-6.12).
        checks.vm-krbd-6-12 = vmtest.mkTest {
          name = "krbd-6-12";
          hostModule.boot.kernelPackages = pkgs.linuxPackages_6_12;
          needsVMs = "its host has a kernel of its own, Linux 6.12";
          testScript = builtins.readFile ./nix/vmtest/krbd-6-12.py;
        };
        checks.vm-krbd-facts = vmtest.mkTest {
          name = "krbd-facts";
          hosts = [ "hostA" "hostB" ];
          needsVMs = "it shows what udev does with the device of a disk, and a container has no udev";
          testScript = builtins.readFile ./nix/vmtest/krbd-facts.py;
        };
        # Tickets that live a minute instead of an hour (make test-vm-block-ends).
        checks.vm-block-ends = vmtest.mkTest {
          name = "block-ends";
          hosts = [ "hostA" "hostB" ];
          osds = 2;
          extraConf = "auth_service_ticket_ttl = 60";
          testScript = builtins.readFile ./nix/vmtest/block-clients.py + "\n" + builtins.readFile ./nix/vmtest/block-ends.py;
        };
        # The same cluster: a Fence that an operator ends by force (make test-vm-fence-forced).
        checks.vm-fence-forced = vmtest.mkTest {
          name = "fence-forced";
          hosts = [ "hostA" "hostB" ];
          osds = 2;
          extraConf = "auth_service_ticket_ttl = 60";
          testScript = builtins.readFile ./nix/vmtest/block-clients.py + "\n" + builtins.readFile ./nix/vmtest/fence-forced.py;
        };
        # hack/test-chart.sh, offline (make test-chart runs it in the dev shell).
        checks.chart = pkgs.callPackage ./nix/chart-check.nix {
          inherit k8sSchemas;
          src = lib.cleanSource ./.;
          chart = "deploy/helm/ectobase-provider-ceph";
          namespace = "ectobase-system";
          golden = "e2e";
        };

        checks.docs = self.packages.${system}.docs;

        # The binaries and their images (nix/packages.nix), x86_64-linux
        # only, tagged with the revision; a dirty tree's ends in -dirty.
        packages = lib.optionalAttrs (system == "x86_64-linux") (import ./nix/packages.nix {
          inherit pkgs;
          rev = self.shortRev or self.dirtyShortRev or "unknown";
        }) // {
          # The documentation site, with core's theme.
          docs = ectobase.lib.docs.mkSite {
            inherit pkgs;
            name = "ectobase-provider-ceph-docs";
            src = lib.fileset.toSource {
              root = ./.;
              # docs/reference shows the chart's values.
              fileset = lib.fileset.unions [ ./zensical.toml ./docs ./deploy/helm/ectobase-provider-ceph/values.yaml ];
            };
          };
          # The single-node Ceph cluster the tests run against.
          # Load it with `make image`. /var/lib/ceph is a volume: BlueStore
          # needs O_DIRECT, which tmpfs lacks, and `docker run --rm`
          # removes it.
          ceph-test-image = pkgs.dockerTools.streamLayeredImage {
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
        };

        # Serves the site while you edit it.
        apps.docs-serve = {
          type = "app";
          program = lib.getExe (ectobase.lib.docs.serve { inherit pkgs; });
        };

        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            golangci-lint
            gnumake
            git
            pkg-config
            ceph # ceph, rbd, rados CLIs
            qemu # qemu-img, qemu-io
            util-linux # prlimit: qemu-img runs under resource limits
            oras
            distribution # the `registry` binary the OCI tests run
            docker-client
            kubernetes-helm
            kubeconform
            # ectoctl of the core above, built when it is first called.
            (writeShellScriptBin "ectoctl" ''exec nix run "path:${ectobase}#ectoctl" -- "$@"'')
            (ectobase.lib.vmtest.program { inherit pkgs; }) # make test-vm
          ];
          # go-ceph links librados and librbd through cgo.
          buildInputs = [ ceph.dev ceph.lib ];
          CGO_ENABLED = "1";
          CGO_CFLAGS = "-I${ceph.dev}/include";
          CGO_LDFLAGS = "-L${ceph.lib}/lib -Wl,-rpath,${ceph.lib}/lib";
          # hack/test-chart.sh validates against these.
          ECTOBASE_K8S_SCHEMAS = k8sSchemas;
          # The volumeprovider's tests run central.
          KUBEBUILDER_ASSETS = ectobase.lib.envtest { inherit pkgs; };
          ECTOBASE_SIM_KUBERNETES_BINARIES = simKubernetes;
        };
      });
}
