GOCACHE ?= $(CURDIR)/.gocache
BIN_DIR ?= $(CURDIR)/bin
DOCKER ?= docker

.PHONY: test test-scripts prepush generate-openapi generate-openapi-check build build-api build-controller build-agent build-drain-agent build-telemetry-agent build-observability-pilot build-image-cache build-edge build-dns build-cli build-app-ssh-image run-api run-controller run-agent run-telemetry-agent

test:
	python3 scripts/generate_postgres_image_catalog.py --check
	python3 -m unittest scripts.test_generate_postgres_image_catalog
	python3 -m unittest scripts.test_baked_postgres scripts.test_release_external_controller
	python3 -m unittest scripts.test_capture_dns_observation_policy
	python3 -m unittest scripts.test_select_production_maintenance scripts.test_select_dns_configuration scripts.test_release_operations
	python3 -m unittest scripts.test_configure_runtime_input
	python3 -m unittest scripts.test_run_longhorn_snapshot_cleanup scripts.test_reconcile_longhorn_snapshot_cleanup scripts.test_plan_longhorn_snapshot_recovery scripts.test_recover_longhorn_snapshot scripts.test_longhorn_snapshot_map
	python3 -m unittest scripts.test_observe_longhorn_cleanup
	go -C tests/snapshot-native-fold test -count=1 ./...
	python3 -m unittest scripts.test_install_compiler_input_zero_temp
	python3 -m unittest scripts.test_install_longhorn_gc
	python3 -m unittest scripts.test_refresh_producer_dependencies
	python3 -m unittest scripts.test_cnpg_backup_retention scripts.test_cnpg_backup_history
	python3 -m unittest discover -s scripts -p test_reconcile_postgres_protection.py
	python3 -m unittest scripts.test_reconcile_app_tcp_transport
	python3 -m unittest scripts.test_runner_workspace_ownership
	python3 -m unittest scripts.test_stage_dns_authority_transition scripts.test_promote_dns_authority
	python3 -m unittest scripts.test_run_ssh_identity_maintenance
	python3 -m unittest scripts.test_reconcile_managed_ssh_runtime
	python3 -m unittest scripts.test_verify_ssh_front_image
	python3 -m unittest scripts.test_stage_managed_ssh_fronts scripts.test_reconcile_fixed_node_retention
	python3 -m unittest scripts.test_configure_edge_offline scripts.test_configure_dynamic_quality scripts.test_dns_availability_recovery
	python3 -m unittest scripts.test_configure_edge_offline_recovery
	python3 -m unittest scripts.test_capacity_observer scripts.test_reconcile_edge_member
	python3 -m unittest scripts.test_reconcile_node_participation scripts.test_configure_edge_release_hold
	python3 -m unittest scripts.test_run_node_worker_handoff scripts.test_node_worker_handoff scripts.test_front_connection_witness
	python3 -m unittest scripts.test_front_activation_witness
	python3 -m unittest scripts.test_check_unselected_front_roll
	python3 -m unittest scripts.test_check_unselected_dns_roll scripts.test_publish_platform_acme_lease
	python3 -m unittest scripts.test_observe_dns_failure_timeline
	python3 -m unittest scripts.test_measure_public_ingress_recovery
	python3 -m unittest scripts.test_observe_managed_ssh_front
	python3 -m unittest scripts.test_select_managed_ssh_transport
	python3 -m unittest scripts.test_publish_storage_policy
	python3 -m unittest scripts.test_verify_storage_audit_api_rollout scripts.test_verify_observation_sample_retention_api_rollout
	python3 -m unittest scripts.test_apply_hosted_dns_writer_handoff scripts.test_verify_hosted_dns_worker scripts.test_verify_hosted_dns_api_rollout
	python3 -m unittest scripts.test_artifact_content_storage
	python3 -m unittest scripts.test_compiler_input_storage
	python3 -m unittest scripts.test_compiler_input_history_compatibility
	python3 -m unittest scripts.test_compiler_input_deadline
	python3 -m unittest scripts.test_verify_managed_ssh_image
	python3 -m unittest scripts.test_reconcile_managed_ssh_keys
	python3 -m unittest scripts.test_observe_worker_standby
	python3 -m unittest scripts.test_provision_observation_worker_database scripts.test_verify_observation_release_revision
	python3 -B -m unittest scripts.test_provision_guardian_route_recovery_preview
	python3 -m unittest scripts.test_prepare_observation_worker_diagnostic_wiring scripts.test_verify_observation_worker_enrollment scripts.test_verify_passive_asn_comparison scripts.test_passive_asn_comparison_access scripts.test_prepare_passive_asn_server_diagnostics scripts.test_passive_asn_backend_policy scripts.test_passive_asn_inventory_access scripts.test_passive_asn_serving_evidence
	python3 -m unittest scripts.test_prepare_passive_asn_comparison_worker_binding
	python3 -m unittest scripts.test_passive_asn_inventory_release scripts.test_passive_asn_comparison_trial scripts.test_passive_asn_trial_journal scripts.test_prepare_passive_asn_trial scripts.test_select_passive_asn_trial_preflight
	python3 -m unittest scripts.test_check_passive_asn_backend_stage scripts.test_prestage_passive_asn_front_accounts
	python3 -B -m unittest scripts.test_verify_route_recovery_schedule_comparison
	python3 -m unittest scripts.test_apply_app_mail_reconcile_handoff scripts.test_verify_app_mail_standby scripts.test_verify_app_mail_runtime_rollout scripts.test_verify_observation_rollback_floor
	python3 -m unittest scripts.test_apply_automation_shadow_handoff scripts.test_verify_automation_shadow_continuity
	python3 -m unittest scripts.test_enroll_cell_member
	python3 -m unittest scripts.test_activate_agent_edge_policy
	python3 -m unittest scripts.test_provision_runtime_agent_identity
	python3 -m unittest scripts.test_publish_agent_edge_shadow
	python3 -m unittest scripts.test_bootstrap_cell_producer scripts.test_bootstrap_dns_producer
	python3 -m unittest scripts.test_cell_producer_lifecycle scripts.test_reconfigure_cell_producer scripts.test_expand_cell_membership scripts.test_reconfigure_physical_dns scripts.test_retire_dns_selector scripts.test_audit_dns_selector_retirement
	python3 -m unittest scripts.test_reconcile_agent_edge_trust
	python3 -m unittest scripts.test_reconcile_dns_transport scripts.test_verify_diagnostic_candidate scripts.test_recover_dns_transport scripts.test_inspect_dns_predecessor scripts.test_retire_dns_hostport
	bash ./scripts/scan_hardcoded_production_facts.sh
	python3 -m unittest scripts.test_reconcile_workload_memory scripts.test_publish_diagnostic_catalog
	python3 -m scripts.test_prepush
	python3 -m scripts.test_prepush_shadow
	python3 -m scripts.test_prepush_replay
	python3 -m scripts.test_prepush_shadow_contract
	python3 -m scripts.test_prepush_local
	python3 -m unittest scripts.test_select_postgres_regressions
	python3 -m unittest scripts.test_verify_k3s_transport
	python3 ./scripts/test_verify_registry_image.py
	env GOCACHE=$(GOCACHE) go test ./internal/declarativerelease ./cmd/fugue-declarative-release ./internal/releasesourceaudit
	env GOCACHE=$(GOCACHE) go run ./cmd/fugue-openapi-gen -spec openapi/openapi.yaml -routes-out internal/api/routes_gen.go -spec-out internal/apispec/spec_gen.go -cli-client-out internal/cli/client_openapi_gen.go -check
	bash ./scripts/test_render_fugue_systemd_units.sh
	bash ./scripts/test_probe_fugue_public_dns.sh
	bash ./scripts/test_traffic_safety_stage0.sh
	python3 ./scripts/test_validate_managed_app_crd_transition.py
	env GOCACHE=$(GOCACHE) go test ./...
	$(MAKE) test-static-edge-observability

test-scripts:
	python3 -m unittest scripts.test_apply_automation_shadow_handoff scripts.test_verify_automation_shadow_continuity
	python3 -m unittest scripts.test_baked_postgres scripts.test_release_external_controller
	python3 -m unittest scripts.test_capture_dns_observation_policy
	python3 -m unittest scripts.test_configure_runtime_input
	python3 -m unittest scripts.test_install_compiler_input_zero_temp
	python3 -m unittest scripts.test_refresh_producer_dependencies
	python3 -m unittest scripts.test_cnpg_backup_retention scripts.test_cnpg_backup_history
	python3 -m unittest discover -s scripts -p test_reconcile_postgres_protection.py
	python3 -m unittest scripts.test_reconcile_app_tcp_transport
	python3 -m unittest scripts.test_check_unselected_front_roll
	python3 -m unittest scripts.test_check_unselected_dns_roll scripts.test_publish_platform_acme_lease
	python3 -m unittest scripts.test_stage_dns_authority_transition scripts.test_promote_dns_authority
	python3 -m unittest scripts.test_configure_edge_offline scripts.test_configure_edge_offline_recovery
	python3 -m unittest scripts.test_run_ssh_identity_maintenance
	python3 -m unittest scripts.test_observe_worker_standby
	python3 -m unittest scripts.test_provision_observation_worker_database scripts.test_verify_observation_release_revision
	python3 -m unittest scripts.test_prepare_observation_worker_diagnostic_wiring scripts.test_verify_observation_worker_enrollment scripts.test_verify_passive_asn_comparison scripts.test_passive_asn_comparison_access scripts.test_prepare_passive_asn_server_diagnostics scripts.test_passive_asn_backend_policy scripts.test_passive_asn_inventory_access scripts.test_passive_asn_serving_evidence
	python3 -m unittest scripts.test_prepare_passive_asn_comparison_worker_binding
	python3 -m unittest scripts.test_passive_asn_inventory_release scripts.test_passive_asn_comparison_trial scripts.test_passive_asn_trial_journal scripts.test_prepare_passive_asn_trial scripts.test_select_passive_asn_trial_preflight
	python3 -m unittest scripts.test_check_passive_asn_backend_stage scripts.test_prestage_passive_asn_front_accounts
	python3 -m unittest scripts.test_enroll_cell_member
	python3 -m unittest scripts.test_activate_agent_edge_policy
	python3 -m unittest scripts.test_provision_runtime_agent_identity
	python3 -m unittest scripts.test_publish_agent_edge_shadow
	python3 -m unittest scripts.test_bootstrap_cell_producer scripts.test_bootstrap_dns_producer
	python3 -m unittest scripts.test_cell_producer_lifecycle scripts.test_reconfigure_cell_producer scripts.test_expand_cell_membership scripts.test_reconfigure_physical_dns scripts.test_retire_dns_selector scripts.test_audit_dns_selector_retirement
	python3 -m unittest scripts.test_reconcile_agent_edge_trust
	python3 -m unittest scripts.test_reconcile_dns_transport scripts.test_verify_diagnostic_candidate scripts.test_recover_dns_transport scripts.test_inspect_dns_predecessor scripts.test_retire_dns_hostport
	python3 -m unittest scripts.test_reconcile_workload_memory scripts.test_publish_diagnostic_catalog
	python3 -m scripts.test_prepush
	python3 -m scripts.test_prepush_shadow
	python3 -m scripts.test_prepush_local
	python3 -m unittest scripts.test_select_postgres_regressions
	python3 -m unittest scripts.test_verify_k3s_transport
	python3 ./scripts/test_verify_registry_image.py
	bash ./scripts/test_render_fugue_systemd_units.sh
	bash ./scripts/test_probe_fugue_public_dns.sh
	bash ./scripts/test_traffic_safety_stage0.sh
	python3 ./scripts/test_validate_managed_app_crd_transition.py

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
	env GOCACHE=$(GOCACHE) go generate ./internal/apispec ./internal/cli

generate-openapi-check:
	env GOCACHE=$(GOCACHE) go run ./cmd/fugue-openapi-gen -spec openapi/openapi.yaml -routes-out internal/api/routes_gen.go -spec-out internal/apispec/spec_gen.go -cli-client-out internal/cli/client_openapi_gen.go -check

build: build-api build-controller build-agent build-drain-agent build-telemetry-agent build-observability-pilot build-image-cache build-edge build-dns build-cli

build-api:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-api ./cmd/fugue-api

build-controller:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-controller ./cmd/fugue-controller

build-agent:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-agent ./cmd/fugue-agent

build-drain-agent:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-drain-agent ./cmd/fugue-drain-agent

build-telemetry-agent:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-telemetry-agent ./cmd/fugue-telemetry-agent

build-observability-pilot:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-observability-pilot ./cmd/fugue-observability-pilot

build-image-cache:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-image-cache ./cmd/fugue-image-cache

build-edge:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-edge ./cmd/fugue-edge
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-edge-front ./cmd/fugue-edge-front
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-ssh-front ./cmd/fugue-ssh-front

build-dns:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-dns ./cmd/fugue-dns

build-cli:
	mkdir -p $(BIN_DIR)
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue ./cmd/fugue

build-app-ssh-image:
	$(DOCKER) build -f Dockerfile.app-ssh -t fugue-app-ssh:dev .

.PHONY: setup-store test-postgres
setup-store:
	env GOCACHE=$(GOCACHE) go run ./cmd/fugue-store-setup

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
	env GOCACHE=$(GOCACHE) go build -o $(BIN_DIR)/fugue-static-edge-manager ./cmd/fugue-static-edge-manager

.PHONY: test-static-edge-observability
test-static-edge-observability:
	bash scripts/test_static_edge_observability.sh
