BIN_DIR ?= $(CURDIR)/bin
DOCKER ?= docker

.PHONY: test test-scripts prepush generate-openapi generate-openapi-check build build-api build-controller build-agent build-drain-agent build-telemetry-agent build-observability-pilot build-image-cache build-edge build-dns build-cli build-app-ssh-image run-api run-controller run-agent run-telemetry-agent

# Exercise independent suites concurrently. Run the separate race/Windows
# builds last, away from the root Go compiler and timing-sensitive tests.
.PHONY: test-go test-extra-scripts
test: generate-openapi-check
	$(MAKE) -j2 test-go test-scripts test-extra-scripts
	$(MAKE) test-static-edge-observability

test-go:
	go test ./...
	go -C tests/snapshot-native-fold test -count=1 ./...

test-scripts:
	python3 -B -m scripts.script_tests all

test-extra-scripts:
	python3 scripts/generate_postgres_image_catalog.py --check
	bash ./scripts/scan_hardcoded_production_facts.sh
	bash ./scripts/test_render_fugue_systemd_units.sh
	bash ./scripts/test_probe_fugue_public_dns.sh
	bash ./scripts/test_traffic_safety_stage0.sh

.PHONY: prepush-shadow prepush-local
prepush-shadow:
	@python3 -m scripts.prepush_shadow

prepush-local:
	@python3 -m scripts.prepush_local

.PHONY: release-check
release-check:
	@bash scripts/check_release_plan.sh "$(or $(PREPUSH_BASE_REF),HEAD^)"

prepush:
	@python3 ./scripts/prepush.py

generate-openapi:
	go generate ./internal/apispec ./internal/cli

generate-openapi-check:
	go run ./cmd/fugue-openapi-gen -spec openapi/openapi.yaml -routes-out internal/api/routes_gen.go -spec-out internal/apispec/spec_gen.go -cli-client-out internal/cli/client_openapi_gen.go -check

build: build-api build-controller build-agent build-drain-agent build-telemetry-agent build-observability-pilot build-image-cache build-edge build-dns build-cli

build-api:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-api ./cmd/fugue-api

build-controller:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-controller ./cmd/fugue-controller

build-agent:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-agent ./cmd/fugue-agent

build-drain-agent:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-drain-agent ./cmd/fugue-drain-agent

build-telemetry-agent:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-telemetry-agent ./cmd/fugue-telemetry-agent

build-observability-pilot:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-observability-pilot ./cmd/fugue-observability-pilot

build-image-cache:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-image-cache ./cmd/fugue-image-cache

build-edge:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-edge ./cmd/fugue-edge
	go build -o $(BIN_DIR)/fugue-edge-front ./cmd/fugue-edge-front
	go build -o $(BIN_DIR)/fugue-ssh-front ./cmd/fugue-ssh-front

build-dns:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-dns ./cmd/fugue-dns

build-cli:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue ./cmd/fugue

build-app-ssh-image:
	$(DOCKER) build -f Dockerfile.app-ssh -t fugue-app-ssh:dev .

.PHONY: setup-store test-postgres
setup-store:
	go run ./cmd/fugue-store-setup

test-postgres:
	bash ./scripts/test_postgres_store.sh

run-api: build-api
	FUGUE_BIND_ADDR=:8080 $(BIN_DIR)/fugue-api

run-controller: build-controller
	$(BIN_DIR)/fugue-controller

run-agent: build-agent
	$(BIN_DIR)/fugue-agent

run-telemetry-agent: build-telemetry-agent
	$(BIN_DIR)/fugue-telemetry-agent

.PHONY: build-static-edge-manager
build-static-edge-manager:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/fugue-static-edge-manager ./cmd/fugue-static-edge-manager

.PHONY: test-static-edge-observability
test-static-edge-observability:
	bash scripts/test_static_edge_observability.sh
