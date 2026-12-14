# Trimmed Makefile mirroring what `kubebuilder init` produces.
# The real Makefile is ~200 lines; this captures the targets you'll touch.

REGISTRY ?= ghcr.io/gke-labs
IMG ?= $(REGISTRY)/pod-migration-controller:$(VERSION)
VERSION ?= $(shell git describe --tags --match 'v*' --dirty 2>/dev/null || echo "v0.1.0-dev")
GIT_COMMIT ?= $(shell git rev-parse HEAD 2>/dev/null || echo "unknown")
BUILD_DATE ?= $(shell git log -1 --format=%cI 2>/dev/null || echo "unknown")

VERSION_PKG := github.com/gke-labs/pod-migration/controller/internal/version
LDFLAGS := -X '$(VERSION_PKG).Version=$(VERSION)' \
	-X '$(VERSION_PKG).GitCommit=$(GIT_COMMIT)' \
	-X '$(VERSION_PKG).BuildDate=$(BUILD_DATE)'
DOCKER_LDFLAGS := -w $(LDFLAGS)

LOCALBIN ?= $(abspath ./bin)
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

CONTROLLER_GEN_VERSION ?= v0.21.0
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen-$(CONTROLLER_GEN_VERSION)

ENVTEST_K8S_VERSION ?= 1.36.2
SETUP_ENVTEST_VERSION ?= v0.25.0
SETUP_ENVTEST ?= $(LOCALBIN)/setup-envtest-$(SETUP_ENVTEST_VERSION)
.PHONY: help generate verify-generate verify-invariant-governance verify-license-headers manifests fmt vet build run envtest test test-only test-t1-invariants test-scale-drain test-workload-class-e2e test-benchmark-compare test-pmprofiler test-t2-guardrail test-t2-guardrail-only test-scalesim test-t3-guardrail test-t3-guardrail-only test-invariant-gen test-t5-guardrail test-t5-guardrail-only test-gpl-source-packager install uninstall deploy undeploy docker-build docker-push controller-gen

VERIFY_ARTIFACTS := api/v1alpha1/zz_generated.deepcopy.go config/crd/bases config/rbac/role.yaml deploy.yaml

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}; {printf "\033[36m%-18s\033[0m %s\n", $$1, $$2}'

controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): | $(LOCALBIN)
	@if [ ! -x "$(CONTROLLER_GEN)" ]; then \
		echo "Installing controller-gen $(CONTROLLER_GEN_VERSION)..."; \
		GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION); \
		if [ "$(LOCALBIN)/controller-gen" != "$(CONTROLLER_GEN)" ]; then \
			mv $(LOCALBIN)/controller-gen $(CONTROLLER_GEN); \
		fi; \
	fi

generate: controller-gen ## Run controller-gen to (re)generate deepcopy methods (zz_generated.deepcopy.go).
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

verify-generate: ## Verify generated files are up to date.
	@TMP_DIR=$$(mktemp -d); \
	VERIFY_FAILED=0; \
	cleanup() { \
		if [ $$VERIFY_FAILED -ne 0 ] && [ -d "$$TMP_DIR" ]; then \
			RESTORE_FAILED=0; \
			for path in $(VERIFY_ARTIFACTS); do \
				if [ -e "$$TMP_DIR/$$path" ]; then \
					rm -rf "$$path"; \
					if ! cp -r "$$TMP_DIR/$$path" "$$(dirname "$$path")/"; then \
						echo "ERROR: Failed to restore $$path from $$TMP_DIR" >&2; \
						RESTORE_FAILED=1; \
					fi; \
				fi; \
			done; \
			if [ $$RESTORE_FAILED -eq 0 ]; then rm -rf "$$TMP_DIR"; else echo "Backup preserved in $$TMP_DIR" >&2; fi; \
		else \
			rm -rf "$$TMP_DIR"; \
		fi; \
	}; \
	trap cleanup EXIT; \
	for path in $(VERIFY_ARTIFACTS); do \
		mkdir -p "$$TMP_DIR/$$(dirname "$$path")"; \
		cp -r "$$path" "$$TMP_DIR/$$(dirname "$$path")/"; \
	done; \
	if ! $(MAKE) generate manifests; then \
		VERIFY_FAILED=1; \
		exit 1; \
	fi; \
	for path in $(VERIFY_ARTIFACTS); do \
		if ! diff -ru "$$TMP_DIR/$$path" "$$path"; then \
			VERIFY_FAILED=1; \
		fi; \
	done; \
	if [ $$VERIFY_FAILED -ne 0 ]; then \
		echo "Error: Generated files ($(VERIFY_ARTIFACTS)) are out of date. Run 'make generate manifests' and commit the changes."; \
		git status --porcelain $(VERIFY_ARTIFACTS); \
		exit 1; \
	fi

manifests: controller-gen ## Generate CRDs, RBAC, and webhook YAML from +kubebuilder:* markers.
	$(CONTROLLER_GEN) rbac:roleName=pod-migration-controller-role crd webhook \
		paths="./..." output:crd:artifacts:config=config/crd/bases
	python3 scripts/assemble_deploy.py

fmt: ; go fmt ./...
vet: ; go vet ./...

build: generate fmt vet ## Compile the manager binary.
	go build -ldflags "$(LDFLAGS)" -o bin/manager cmd/main.go

run: generate fmt vet manifests ## Run reconcilers against the current kubeconfig.
	# NB: webhooks need to run in-cluster with a serving cert; `make run` is for reconciler iteration,
	# so it serves them on throwaway webhook path secrets.
	@dir="$$(mktemp -d)"; trap 'rm -rf "$$dir"' EXIT; \
	openssl rand -hex 32 >"$$dir/eviction" && openssl rand -hex 32 >"$$dir/mutating" && \
	go run -ldflags "$(LDFLAGS)" ./cmd/main.go \
		--eviction-webhook-path-secret-file="$$dir/eviction" --mutating-webhook-path-secret-file="$$dir/mutating"

envtest: $(SETUP_ENVTEST) ## Download setup-envtest locally if necessary.
$(SETUP_ENVTEST): | $(LOCALBIN)
	@if [ ! -x "$(SETUP_ENVTEST)" ]; then \
		echo "Installing setup-envtest $(SETUP_ENVTEST_VERSION)..."; \
		GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-runtime/tools/setup-envtest@$(SETUP_ENVTEST_VERSION); \
		if [ "$(LOCALBIN)/setup-envtest" != "$(SETUP_ENVTEST)" ]; then \
			mv $(LOCALBIN)/setup-envtest $(SETUP_ENVTEST); \
		fi; \
	fi

test: generate fmt vet manifests envtest ## Run unit + envtest suite.
	@KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path || $(SETUP_ENVTEST) use -p path)"; \
	if [ -z "$$KUBEBUILDER_ASSETS" ]; then \
		echo "Error: setup-envtest failed to locate Kubernetes assets for version $(ENVTEST_K8S_VERSION)." >&2; \
		exit 1; \
	fi; \
	KUBEBUILDER_ASSETS="$$KUBEBUILDER_ASSETS" go test ./... -coverprofile cover.out

test-only: fmt vet envtest ## Run unit + envtest suite without regenerating code/manifests.
	@KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path || $(SETUP_ENVTEST) use -p path)"; \
	if [ -z "$$KUBEBUILDER_ASSETS" ]; then \
		echo "Error: setup-envtest failed to locate Kubernetes assets for version $(ENVTEST_K8S_VERSION)." >&2; \
		exit 1; \
	fi; \
	KUBEBUILDER_ASSETS="$$KUBEBUILDER_ASSETS" go test ./... -coverprofile cover.out

test-t1-invariants: envtest ## Run T1 per-merge envtest fault-injection matrix under strict mode.
	@KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path || $(SETUP_ENVTEST) use -p path)"; \
	if [ -z "$$KUBEBUILDER_ASSETS" ]; then \
		echo "Error: setup-envtest failed to locate Kubernetes assets for version $(ENVTEST_K8S_VERSION)." >&2; \
		exit 1; \
	fi; \
	KUBEBUILDER_ASSETS="$$KUBEBUILDER_ASSETS" go test -v -race -count=1 ./internal/controller -run TestT1_EnvtestFaultInjectionMatrix

test-scale-drain: envtest ## Run 100-pod concurrent drain scale regression gate under strict invariant mode (#251).
	../verification-suite/run_scale_drain_gate.sh

test-workload-class-e2e: ## Run joint gke-labs/workload-class x pod-migration E2E self-test (#296).
	../verification-suite/run_workload_class_e2e.sh --self-test

test-benchmark-compare: ## Run the CRIU vs gVisor benchmark driver's offline self-test and shellcheck (#354).
	@if command -v shellcheck >/dev/null 2>&1; then shellcheck -x ../verification-suite/run_benchmark_compare.sh; else echo "shellcheck not found: skipped"; fi
	../verification-suite/run_benchmark_compare.sh --self-test

test-engine-conformance: ## Run snapshot engine contract conformance suite (#108).
	go test -v -race -count=1 ./internal/engine/conformance/...

test-pmprofiler: ## Run unit tests for tools/pmprofiler.
	@test "$$(awk '/^go / {print $$2}' go.mod)" = "$$(awk '/^go / {print $$2}' ../tools/pmprofiler/go.mod)" || { echo "Error: go version mismatch between controller/go.mod and tools/pmprofiler/go.mod" >&2; exit 1; }
	cd ../tools/pmprofiler && go test -v -race ./...

test-t2-guardrail: test-pmprofiler ## Run T2 guardrail scenario runner offline self-test.
	../verification-suite/run_guardrail_t2.sh --self-test

test-t2-guardrail-only: ## Run T2 guardrail scenario runner offline self-test without prerequisites.
	../verification-suite/run_guardrail_t2.sh --self-test

test-scalesim: ## Run unit tests for tools/scalesim analytical capacity model.
	@test "$$(awk '/^go / {print $$2}' go.mod)" = "$$(awk '/^go / {print $$2}' ../tools/scalesim/go.mod)" || { echo "Error: go version mismatch between controller/go.mod and tools/scalesim/go.mod" >&2; exit 1; }
	cd ../tools/scalesim && go test -v -race ./...

test-t3-guardrail: test-pmprofiler test-scalesim ## Run T3 pmprofiler SLO gate self-test and scalesim capacity model.
	../verification-suite/run_guardrail_t3_scale.sh --self-test

test-t3-guardrail-only: ## Run T3 guardrail self-test without prerequisites.
	../verification-suite/run_guardrail_t3_scale.sh --self-test

verify-invariant-governance: ## Run T0 Two-Lane CODEOWNERS governance gate.
	../verification-suite/verify_invariant_governance.sh --self-test
	../verification-suite/verify_invariant_governance.sh

verify-license-headers: ## Fail on any Go file without the Apache-2.0 header (#133).
	../verification-suite/verify_license_headers.sh

test-invariant-gen: ## Run unit tests for tools/invariant-gen blind-spot detector & replay verifier.
	@test "$$(awk '/^go / {print $$2}' go.mod)" = "$$(awk '/^go / {print $$2}' ../tools/invariant-gen/go.mod)" || { echo "Error: go version mismatch between controller/go.mod and tools/invariant-gen/go.mod" >&2; exit 1; }
	cd ../tools/invariant-gen && go test -count=1 -v -race ./...

test-t5-guardrail: verify-invariant-governance test-pmprofiler test-invariant-gen ## Run T5 invariant evolution pipeline self-test.
	../verification-suite/run_guardrail_t5_evolution.sh --self-test

test-t5-guardrail-only: ## Run T5 invariant evolution pipeline self-test without prerequisites.
	../verification-suite/run_guardrail_t5_evolution.sh --self-test

test-gpl-source-packager: ## Run release and install tooling self-tests (GPL source packager, Dockerfile notices, in-image notice verifier, manifest renderer, image signing, webhook path secrets).
	../tools/release/package_gpl_sources_test.sh
	../tools/release/dockerfile_notices_test.sh
	../tools/release/verify_notices_test.sh
	../tools/release/render_manifests_test.sh
	../tools/release/sign_images_test.sh
	../patches/fill-webhook-path-secrets_test.sh

install: manifests ## Install CRDs into the K8s cluster and wait for them to be ready.
	kubectl apply -f config/crd/bases/
	kubectl wait --for=condition=established --timeout=60s crd/podmigrations.podmigration.gke.io crd/podmigrationjobs.podmigration.gke.io

uninstall: manifests ## Uninstall CRDs from the K8s cluster.
	kubectl delete --ignore-not-found=true -f config/crd/bases/

deploy: install ## Deploy controller (Deployment + RBAC + webhooks) to the cluster, keeping the cluster's webhook path secrets (see ../patches/fill-webhook-path-secrets.sh).
	@echo "Applying deploy.yaml with image $(IMG)"
	@sed 's|<YOUR_CONTROLLER_IMAGE>|$(IMG)|g' deploy.yaml | ../patches/fill-webhook-path-secrets.sh | kubectl apply -f -

undeploy: ## Undeploy controller from the cluster.
	@if kubectl get crd podmigrationjobs.podmigration.gke.io >/dev/null 2>&1; then \
		kubectl delete podmigrationjobs.podmigration.gke.io --all --all-namespaces --ignore-not-found=true --wait=true --timeout=150s || true; \
		kubectl get podmigrationjobs.podmigration.gke.io -A -o jsonpath='{range .items[*]}{.metadata.namespace}{" "}{.metadata.name}{"\n"}{end}' 2>/dev/null | while read -r ns name; do \
			[ -n "$$name" ] && kubectl patch podmigrationjob.podmigration.gke.io -n "$$ns" "$$name" --type=merge -p '{"metadata":{"finalizers":null}}' || true; \
		done; \
	fi
	@if kubectl get crd podmigrations.podmigration.gke.io >/dev/null 2>&1; then \
		kubectl delete podmigrations.podmigration.gke.io --all --all-namespaces --ignore-not-found=true --wait=true --timeout=600s || true; \
	fi
	kubectl delete --ignore-not-found=true -f deploy.yaml
	$(MAKE) uninstall

docker-build: ## Build docker image for the controller.
	DOCKER_BUILDKIT=1 docker build --build-arg LDFLAGS="$(DOCKER_LDFLAGS)" -t $(IMG) .

docker-push: ## Push docker image for the controller.
	docker push $(IMG)
