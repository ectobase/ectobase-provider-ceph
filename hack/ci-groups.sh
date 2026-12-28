# shellcheck shell=bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The groups of hack/ci.sh in this repository: NAME WHEN MINUTES DESCRIPTION. A draft pull request
# runs those with draft. A ready one and main run those with ready too. Once a week main runs all,
# those with weekly too. After the minutes the job is stopped.
#
# The machines of vm, block-ends and fence-forced are VMs, and containers on a hosted runner. Those of
# vm-kernel are always VMs.
# shellcheck disable=SC2034 # hack/ci.sh reads it
groups='
lint         draft  30  linters, workflows, scripts
generated    ready  30  generated files, go.mod, go.sum and the vendor hash are current
nix          ready  60  the chart, the documentation, all packages, each image starts
govulncheck  ready  20  known vulnerabilities that the Go code calls
unit         ready  60  every Go test, against a Ceph in Docker and with an API server
simulator    ready  40  hosts that are lost, reboot and return, in the simulator of core with a Ceph in Docker
vm           ready  45  everything that maps a disk, with the kernel of a host
vm-kernel    ready  30  Linux 6.12 with keys of type aes, and what the kernel and udev do with a disk
block-ends   ready  40  a client that was cut off writes nothing, also after its block has ended
fence-forced ready  40  what a Fence lets through that an operator ends by force
'

# go-ceph needs the tag of the Ceph release, also in govulncheck. The Makefile sets it by itself.
export GOFLAGS=-tags=tentacle

run_unit() {
  make image
  suite -timeout 45m -- ./...
}

run_simulator() { make test-simulator; }

run_vm() {
  sudo bash hack/diag.sh &
  local rc=0
  make test-vm || rc=$?
  sudo pkill -f hack/diag.sh
  sudo journalctl -u multipathd -u udisks2 --no-pager | tail -80
  return $rc
}

# test-vm-facts prints what the kernel does. It checks little, but it has to keep running.
run_vm_kernel() {
  export VMTEST_MACHINES=vms
  make test-vm-6.12
  make test-vm-facts
}

run_block_ends() { make test-vm-block-ends; }

run_fence_forced() { make test-vm-fence-forced; }
