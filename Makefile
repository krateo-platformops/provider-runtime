# Set the shell to bash always
SHELL := /bin/bash

# Look for a .env file, and if present, set make variables from it.
ifneq (,$(wildcard ./.env))
	include .env
	export $(shell sed 's/=.*//' .env)
endif

KIND_CLUSTER_NAME ?= local-dev
KUBECONFIG ?= $(HOME)/.kube/config

VERSION := $(shell git describe --always --tags | sed 's/-/./2' | sed 's/-/./2')
ifndef VERSION
VERSION := 0.0.0
endif

# Tools
KIND=$(shell which kind)
LINT=$(shell which golangci-lint)
KUBECTL=$(shell which kubectl)
SED=$(shell which sed)

.DEFAULT_GOAL := help

.PHONY: generate
generate: tidy ## generate all CRDs
	go generate ./...


.PHONY: tidy
tidy: ## go mod tidy
	go mod tidy

.PHONY: test
test: ## go test
	go test -v ./...

# One shard of a package's tests, as CI's credentialuse job runs them. The
# tests that need envtest need KUBEBUILDER_ASSETS set.
PKG ?= ./pkg/credentialuse
SHARD ?= 1
SHARDS ?= 4
.PHONY: test-shard
test-shard: ## run one shard of a package's tests: make test-shard PKG=./pkg/credentialuse SHARD=1 SHARDS=4
	hack/test-shard.sh $(PKG) $(SHARD) $(SHARDS) -race

# The same checks as the hack-module CI job: hack/rlgov-measure is a nested
# module that uses this one through a replace.
.PHONY: check-hack
check-hack: ## tidy, build and vet hack/rlgov-measure
	cd hack/rlgov-measure && go mod tidy -diff && go build -o /dev/null ./... && go vet ./...

.PHONY: lint
lint: ## go lint
	$(LINT) run

.PHONY: kind-up
kind-up: ## starts a KinD cluster for local development
	@$(KIND) get kubeconfig --name $(KIND_CLUSTER_NAME) >/dev/null 2>&1 || $(KIND) create cluster --name=$(KIND_CLUSTER_NAME)

.PHONY: kind-down
kind-down: ## shuts down the KinD cluster
	@$(KIND) delete cluster --name=$(KIND_CLUSTER_NAME)


.PHONY: help
help: ## print this help
	@grep -E '^[a-zA-Z\._-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}'