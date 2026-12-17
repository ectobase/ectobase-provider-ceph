#!/bin/sh
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# load-modules.sh MODULE...: the volumeplugin's init container. Loads each
# module that /sys/module lacks with modprobe, from the host's module tree
# mounted at /lib/modules. A loaded (or built-in) module is skipped: kmod
# fails even for a loaded module when the tree lacks it (NixOS's
# /lib/modules is empty).
set -eu
for m in "$@"; do
  if [ -d "/sys/module/$m" ]; then
    echo "$m is loaded"
  else
    modprobe "$m"
    echo "loaded $m"
  fi
done
