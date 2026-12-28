# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The machines of the tests that need root and krbd: a single-node Ceph cluster ("ceph", with the
# bootstrap script of the test container) and hosts ("hostA", "hostB") on one network. What a test is,
# and how it runs, is core's (lib.vmtest, https://ectobase.dev/contribute/vm-tests/).
#
# mkTest { name; hosts ? [ "hostA" ]; hostModule ? {}; osds ? 1; extraConf ? ""; needsVMs ? null; testScript; }
# is a test with these hosts. hostModule is more of their configuration, extraConf more of the Ceph
# daemons' [global]. The script's prelude (prelude.py) defines ceph_ready() and helpers.
{ pkgs, vmtest }:
let
  lib = pkgs.lib;
  cephBootstrap = pkgs.writeShellApplication {
    name = "ceph-test-bootstrap";
    runtimeInputs = with pkgs; [ ceph coreutils gnugrep ];
    text = builtins.readFile ../../hack/ceph-test/ceph-test-bootstrap.sh;
  };
  cephNode = { osds, extraConf }: { config, ... }: {
    virtualisation.memorySize = 2048 + 1024 * osds;
    virtualisation.diskSize = 8192;
    # For ss -K.
    boot.kernelModules = [ "tcp_diag" ];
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
  # Reads each disk whose content nobody recognised, as the rule of bcache-tools does on Ubuntu and
  # Debian. In nixpkgs that rule leaves the reading out.
  readsDisks = pkgs.writeTextFile {
    name = "reads-disks";
    destination = "/lib/udev/rules.d/69-reads-disks.rules";
    text = ''
      ACTION!="remove", SUBSYSTEM=="block", KERNEL=="dm-*|rbd*", ENV{DM_UDEV_DISABLE_OTHER_RULES_FLAG}!="1", ENV{ID_FS_TYPE}!="?*", IMPORT{program}="${pkgs.coreutils}/bin/dd if=$tempnode of=/dev/null bs=4096 count=1 status=none"
    '';
  };
  hostNode = {
    services.udev.packages = [ readsDisks ];
    virtualisation.memorySize = 2048;
    virtualisation.diskSize = 2048;
    # rbd; device-mapper for the volumeplugin's devices; the others to break and to drop connections.
    boot.kernelModules = [ "rbd" "dm_mod" "tcp_diag" "nf_tables" ];
    environment.systemPackages = with pkgs; [ ceph keyutils util-linux e2fsprogs jq strace lvm2 nftables ];
  };
in
{
  mkTest = { name, hosts ? [ "hostA" ], hostModule ? { }, osds ? 1, extraConf ? "", needsVMs ? null, testScript }:
    vmtest.mkTest {
      inherit pkgs name needsVMs;
      machines = { ceph = cephNode { inherit osds extraConf; }; }
        // lib.genAttrs hosts (_: { imports = [ hostNode hostModule ]; });
      testScript = builtins.readFile ./prelude.py + "\n" + testScript;
    };
}
