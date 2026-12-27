# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0

GO ?= go
# go-ceph's build tag for the Ceph release the dev shell links against:
# Ceph 20 is tentacle.
GOTAGS ?= tentacle
LOCALBIN := $(CURDIR)/bin
TEST_TIMEOUT ?= 30m
# The Ceph test image: flake output ceph-test-image, tagged with nixpkgs'
# ceph version. internal/cephtest's DefaultImage must match.
CEPH_TEST_IMAGE ?= localhost/ectobase/ceph-test:20.2.4
# envtest's kube-apiserver and etcd (setup-envtest, a tool of go.mod),
# downloaded into bin/k8s: the volumeprovider's RBAC test runs central.
ENVTEST_K8S_VERSION ?= 1.33.0

.PHONY: all
all: build

.PHONY: build
build: ## Build every package
	$(GO) build -tags $(GOTAGS) ./...

.PHONY: binaries
binaries: ## Build the binaries into bin/
	$(GO) build -tags $(GOTAGS) -o $(LOCALBIN)/ ./cmd/...

.PHONY: generate
generate: ## Run go generate (nothing is generated yet)
	$(GO) generate -tags $(GOTAGS) ./...

.PHONY: docs-reference
docs-reference: export GOFLAGS := -tags=$(GOTAGS)
docs-reference: ## Write the help of each command to docs/reference, for the site
	hack/docs-reference.sh

.PHONY: generated
generated: generate docs-reference tidy vendor-hash ## Bring every generated file up to date (CI checks it)

.PHONY: ci
ci: ## Run a group of CI, GROUP=NAME, or list the groups
	hack/ci.sh $(if $(GROUP),run $(GROUP),list)

.PHONY: fmt
fmt: ## Format the sources
	$(GO) fmt ./...

.PHONY: vet
vet: ## Run go vet
	$(GO) vet -tags $(GOTAGS) ./...

.PHONY: lint
lint: ## Run golangci-lint (the build tags come from .golangci.yml)
	golangci-lint run ./...
	golangci-lint run --build-tags $(GOTAGS),simtest ./...

.PHONY: tidy
tidy: ## Tidy go.mod (never prompts for git credentials)
	GOWORK=off GIT_TERMINAL_PROMPT=0 $(GO) mod tidy

.PHONY: image
image: ## Build the Ceph test image with Nix and load it into Docker
	"$$(nix build --no-link --print-out-paths .#ceph-test-image)" | docker load

.PHONY: envtest-assets
envtest-assets: ## Download envtest's kube-apiserver and etcd into bin/k8s and print their directory
	@$(GO) tool setup-envtest use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path

.PHONY: test
test: image ## Run every test (needs Docker; the Ceph tests start the test image; envtest for central)
	KUBEBUILDER_ASSETS="$$($(MAKE) -s envtest-assets)" ECTOBASE_CEPH_TEST_IMAGE=$(CEPH_TEST_IMAGE) $(GO) test -tags $(GOTAGS) -timeout $(TEST_TIMEOUT) ./... $(testargs)

# A process stands in for each mapping of the kernel client (pkg/krbdplugin/sim_client_test.go).
.PHONY: test-simulator
test-simulator: image ## Run the provider and the volume plugin in core's simulator, against the Ceph test image (needs Docker; no root, no VM)
	$(GO) build -o $(LOCALBIN)/ectobase-sim github.com/ectobase/ectobase/cmd/ectobase-sim
	ECTOBASE_SIM_BINARY=$(LOCALBIN)/ectobase-sim ECTOBASE_CEPH_TEST_IMAGE=$(CEPH_TEST_IMAGE) \
		$(GO) test -tags $(GOTAGS),simtest -timeout $(TEST_TIMEOUT) -count=1 -v -run '^TestSim(Client|ulator)$$' ./pkg/krbdplugin $(testargs)

# The NixOS VM tests: the test binaries are built here, in the dev shell,
# and run as root in VMs (nix/vmtest) that share this host's /nix/store.
# The driver keeps its VLAN's vde socket (vdeN.ctl) and the VMs' state in
# XDG_RUNTIME_DIR: a private one per run keeps concurrent runs apart, and
# short, under the socket path's 108 bytes. It goes when the run ends,
# failed or not.
VMTEST_BIN ?= $(CURDIR)/bin/vmtest
VMTEST_RUN ?=

# The rows of core's VolumePlugin suite that hold two read-write holders
# of one volume staged on one host at once (a supersession, or a dual
# hold promoted there): on krbd every read-write mapping is exclusive, so
# the second is refused, by design (§4.24). TestConformanceFake runs them;
# test/endtoend runs the dual hold across hosts.
KRBD_CONFORMANCE_SKIP := TestConformance/(a_superseded_holder|dual-hold|Promote_is_a_no-op|Promote_below_the_active_epoch|a_promoted_holder_is_re-acquired|Unstage_always_succeeds)

# vmtest-driver runs flake check $(1)'s test driver, with the binaries of
# $(VMTEST_BIN).
define vmtest-driver
	rt=$$(mktemp -d /tmp/vmt.XXXXXX) && trap 'rm -rf "$$rt"' EXIT && trap 'exit 130' INT TERM && \
	cd $(VMTEST_BIN) && XDG_RUNTIME_DIR="$$rt" ECTOBASE_VMTEST_BIN=$(VMTEST_BIN) ECTOBASE_VMTEST_PATH="$$PATH" ECTOBASE_VMTEST_RUN='$(VMTEST_RUN)' \
		"$$(nix build --no-link --print-out-paths .#checks.$$(nix eval --raw --impure --expr builtins.currentSystem).$(1).driver)/bin/nixos-test-driver"
endef

.PHONY: test-vm
test-vm: ## Run the tests that need root and krbd in NixOS VMs (needs /dev/kvm, no root)
	rm -rf $(VMTEST_BIN) && mkdir -p $(VMTEST_BIN)
	$(GO) test -c -tags $(GOTAGS) -o $(VMTEST_BIN)/cephtest.test ./internal/cephtest
	echo 'TestCreateAndRemoveImage|TestVolumesAndUsers|TestReadOnlyUser' > $(VMTEST_BIN)/cephtest.test.run
	$(GO) test -c -tags $(GOTAGS) -o $(VMTEST_BIN)/krbdplugin.test ./pkg/krbdplugin
	echo '$(KRBD_CONFORMANCE_SKIP)' > $(VMTEST_BIN)/krbdplugin.test.skip
	$(GO) test -c -tags $(GOTAGS) -o $(VMTEST_BIN)/endtoend.test ./test/endtoend
	$(call vmtest-driver,vm-krbd)

.PHONY: test-vm-6.12
test-vm-6.12: ## Map on Linux 6.12, whose krbd cannot use aes256k keys, with --attachment-key-type=aes, in NixOS VMs (needs /dev/kvm, no root)
	rm -rf $(VMTEST_BIN) && mkdir -p $(VMTEST_BIN)
	$(GO) test -c -tags $(GOTAGS) -o $(VMTEST_BIN)/krbdplugin.test ./pkg/krbdplugin
	echo 'TestKrbdOldKernelRefusesAES256K|TestKrbdFenceOfAClientThatNobodySees' > $(VMTEST_BIN)/krbdplugin.test.run
	$(GO) test -c -tags $(GOTAGS) -o $(VMTEST_BIN)/endtoend.test ./test/endtoend
	echo 'TestImportPublishStageRead|TestHandoverRing' > $(VMTEST_BIN)/endtoend.test.run
	$(call vmtest-driver,vm-krbd-6-12)

.PHONY: test-vm-block-ends
test-vm-block-ends: ## Show in NixOS VMs that a cut off client writes nothing, also after its block has ended by itself (needs /dev/kvm, no root)
	rm -rf $(VMTEST_BIN) && mkdir -p $(VMTEST_BIN)
	$(GO) test -c -tags $(GOTAGS) -o $(VMTEST_BIN)/rbdruntime.test ./pkg/rbdruntime
	$(call vmtest-driver,vm-block-ends)

# Binaries of its own, so that it can run beside the one above.
.PHONY: test-vm-fence-forced
test-vm-fence-forced: VMTEST_BIN := $(CURDIR)/bin/vmtest-fence-forced
test-vm-fence-forced: ## Show in NixOS VMs what a Fence that is ended by force lets through, and one that ends by itself does not (needs /dev/kvm, no root)
	rm -rf $(VMTEST_BIN) && mkdir -p $(VMTEST_BIN)
	$(GO) test -c -tags $(GOTAGS) -o $(VMTEST_BIN)/rbdruntime.test ./pkg/rbdruntime
	$(call vmtest-driver,vm-fence-forced)

# The package whose vendor directory nix/vendor-hash pins.
VENDOR_PACKAGE := ectobase-ceph-volumeplugin
# The images (flake outputs image-<name>): ghcr.io/ectobase/<name>:<revision>.
IMAGES := ectobase-ceph-volumeprovider ectobase-ceph-volumeplugin

.PHONY: vendor-hash
vendor-hash: ## Set nix/vendor-hash to the Go modules of go.mod and go.sum (after every change of them)
	hack/update-vendor-hash.sh $(VENDOR_PACKAGE)

.PHONY: images
images: ## Build every image with Nix and load it into Docker
	@set -e; for i in $(IMAGES); do docker load -i "$$(nix build --no-link --print-out-paths .#image-$$i)"; done

.PHONY: test-images
test-images: images ## Run each image's binary with --help, by name too (the exec probes), qemu-img's rbd driver, and the chart's module-loading script in the volumeplugin image
	@set -e; for i in $(IMAGES); do \
		ref="ghcr.io/ectobase/$$i:$$(nix eval --raw .#image-$$i.imageTag)"; \
		out="$$(docker run --rm "$$ref" --help 2>&1)" || { echo "$$ref --help failed: $$out"; exit 1; }; \
		test -n "$$out" || { echo "$$ref --help printed nothing"; exit 1; }; \
		docker run --rm --entrypoint "$$i" "$$ref" --help >/dev/null 2>&1 || { echo "$$ref: $$i is not on PATH (the chart's exec probes run it by name)"; exit 1; }; \
		echo "ok $$ref"; \
	done
	ref="ghcr.io/ectobase/ectobase-ceph-volumeprovider:$$(nix eval --raw .#image-ectobase-ceph-volumeprovider.imageTag)"; \
		docker run --rm --entrypoint qemu-img "$$ref" --help | grep -qw rbd || { echo "$$ref: qemu-img has no rbd driver"; exit 1; }; \
		echo "ok $$ref: qemu-img with rbd"
	hack/test-load-modules.sh "ghcr.io/ectobase/ectobase-ceph-volumeplugin:$$(nix eval --raw .#image-ectobase-ceph-volumeplugin.imageTag)"

.PHONY: push-images
push-images: images ## Push every image to ghcr.io (for CI; needs a login)
	@set -e; for i in $(IMAGES); do docker push "ghcr.io/ectobase/$$i:$$(nix eval --raw .#image-$$i.imageTag)"; done

CHART := deploy/helm/ectobase-provider-ceph

.PHONY: test-chart
test-chart: ## Lint, render and validate the chart (kubeconform, Kubernetes 1.33) and compare its golden file
	hack/test-chart.sh $(CHART) ectobase-system e2e

.PHONY: chart-golden
chart-golden: ## Rewrite the chart's golden file (deploy/helm/testdata) from its render
	UPDATE_GOLDEN=1 hack/test-chart.sh $(CHART) ectobase-system e2e

# The sibling checkouts make dev-workspace puts into ../go.work. Add
# apiserver-kit to work on it too (its checkout is the v0.6.0-based fork).
WORKSPACE_MODULES ?= ectobase ectobase/eri ectobase-provider-ceph ectobase-provider-cloud-hypervisor ectobase-provider-evpn

.PHONY: dev-workspace
dev-workspace: ## Write ../go.work using the sibling checkouts, for local multi-repo work (untracked; GOWORK=off ignores it)
	hack/dev-workspace.sh $(WORKSPACE_MODULES)

.PHONY: bump-core
bump-core: ## Require core and its ERI module at REV, a pushed core commit: go.mod, go.sum, flake.nix, flake.lock and nix/vendor-hash
	@test -n "$(REV)" || { echo "usage: make bump-core REV=<core commit>"; exit 2; }
	hack/bump-core.sh $(REV) $(VENDOR_PACKAGE)
