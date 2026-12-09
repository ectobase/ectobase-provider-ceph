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

.PHONY: fmt
fmt: ## Format the sources
	$(GO) fmt ./...

.PHONY: vet
vet: ## Run go vet
	$(GO) vet -tags $(GOTAGS) ./...

.PHONY: lint
lint: ## Run golangci-lint (the build tags come from .golangci.yml)
	golangci-lint run ./...

.PHONY: tidy
tidy: ## Tidy go.mod
	$(GO) mod tidy

.PHONY: image
image: ## Build the Ceph test image with Nix and load it into Docker
	"$$(nix build --no-link --print-out-paths .#ceph-test-image)" | docker load

.PHONY: test
test: image ## Run every test (needs Docker; the Ceph tests start the test image)
	ECTOBASE_CEPH_TEST_IMAGE=$(CEPH_TEST_IMAGE) $(GO) test -tags $(GOTAGS) -timeout $(TEST_TIMEOUT) ./... $(testargs)
