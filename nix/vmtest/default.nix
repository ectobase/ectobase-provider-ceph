# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The NixOS VM test harness: a single-node Ceph cluster ("ceph", the test
# container's bootstrap script as a service) and host nodes on one VLAN,
# for the tests that need root and krbd. The developer's host needs
# /dev/kvm only: the VMs run as the user's processes.
#
# mkTest { name; hosts ? [ "hostA" ]; kernelPackages ? null; osds ? 1;
# extraConf ? ""; testScript; }
# returns pkgs.testers.runNixOSTest's result; kernelPackages, when set,
# is the hosts' kernel (pkgs.linuxPackages_6_12, say), else NixOS's
# default; extraConf is more of the Ceph daemons' [global]. `make test-vm`
# runs its `.driver` outside the Nix sandbox: the VMs then see the host's
# whole /nix/store, so the Go test binaries the dev shell builds (and the
# dev shell's tools, by PATH) run in them; copy_from_host hands the binaries
# over.
#
# The script's prelude (prelude.py) defines ceph_ready() and helpers.
# ectobase-provider-cloud-hypervisor keeps a copy of this harness, with its
# own host additions (nix/vmtest there): a flake cannot take a sibling
# checkout as an input.
{ pkgs }:
let
  lib = pkgs.lib;
  cephBootstrap = pkgs.writeShellApplication {
    name = "ceph-test-bootstrap";
    runtimeInputs = with pkgs; [ ceph coreutils gnugrep ];
    text = builtins.readFile ../../hack/ceph-test/ceph-test-bootstrap.sh;
  };
  common = {
    networking.firewall.enable = false;
    virtualisation.cores = 2;
    documentation.enable = false;
  };
  cephNode = { osds, extraConf }: { config, ... }: common // {
    virtualisation.memorySize = 2048 + 1024 * osds;
    virtualisation.diskSize = 8192;
    environment.systemPackages = [ pkgs.ceph ];
    systemd.services.ceph-test = {
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      environment = {
        MON_IP = config.networking.primaryIPAddress;
        CEPH_OUT = "/var/lib/ceph-test";
        CEPH_DATA = "/var/lib/ceph";
        OSDS = toString osds;
        EXTRA_CONF = extraConf;
        OSD_SIZE_BYTES = toString (6 * 1024 * 1024 * 1024);
      };
      serviceConfig.ExecStart = "${cephBootstrap}/bin/ceph-test-bootstrap";
    };
  };
  hostNode = kernelPackages: { ... }: common // {
    boot.kernelPackages = lib.mkIf (kernelPackages != null) kernelPackages;
    virtualisation.memorySize = 2048;
    virtualisation.diskSize = 2048;
    # rbd, and device-mapper for a migration target's staging.
    boot.kernelModules = [ "rbd" "dm_mod" ];
    environment.systemPackages = with pkgs; [ ceph keyutils util-linux jq strace lvm2 nftables ];
  };
in
{
  mkTest = { name, hosts ? [ "hostA" ], kernelPackages ? null, osds ? 1, extraConf ? "", testScript }:
    pkgs.testers.runNixOSTest {
      inherit name;
      nodes = { ceph = cephNode { inherit osds extraConf; }; } // lib.genAttrs hosts (_: hostNode kernelPackages);
      testScript = builtins.readFile ./prelude.py + "\n" + testScript;
    };
}
