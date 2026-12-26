# Relayna SDK Makefile.

# --------------------------------------------------------------------------- #
#  Variables
# --------------------------------------------------------------------------- #
UV              := uv run
RUFF            := $(UV) ruff
TY              := $(UV) ty
COVERAGE        := $(UV) coverage
PYTEST          := $(UV) pytest
PIP_AUDIT       := uv tool run --from pip-audit==2.10.1 pip-audit
SDK_PY_PATHS     := src tests benchmarks

#  Ruff & Black share the same default 88-char line length.                   #
#  Set your project-wide preference *once* here and both the linter           #
#  and the formatter will respect it (docs:                                    #
#     https://docs.astral.sh/ruff/settings/#line-length).                      #
LINE_LENGTH     := 120

# Tell Ruff the desired style (black-compatible but 100 chars wide).
RUFF_FLAGS      := --line-length $(LINE_LENGTH)

# --------------------------------------------------------------------------- #
#  Default target (runs when you just type `make`)
# --------------------------------------------------------------------------- #
.DEFAULT_GOAL := help

# Rule descriptions are picked up by the help target.
.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-18s\033[0m %s\n", $$1, $$2}'

# --------------------------------------------------------------------------- #
#  Dependency management
# --------------------------------------------------------------------------- #
.PHONY: sync
sync: ## Create/refresh the SDK development environment
	uv sync --extra dev

# --------------------------------------------------------------------------- #
#  Code quality
# --------------------------------------------------------------------------- #
.PHONY: format
format: ## Re-format the SDK workspace with Ruff
	$(RUFF) format $(SDK_PY_PATHS) $(RUFF_FLAGS)

.PHONY: format-check
format-check: ## Check SDK formatting with Ruff
	$(RUFF) format --check $(SDK_PY_PATHS) $(RUFF_FLAGS)

.PHONY: lint
lint: ## Run Ruff in lint-only mode for the SDK workspace
	$(RUFF) check $(SDK_PY_PATHS) $(RUFF_FLAGS)

.PHONY: fix
fix: ## Lint + safe auto-fixes for the SDK workspace
	$(RUFF) check $(SDK_PY_PATHS) --fix $(RUFF_FLAGS)

.PHONY: typecheck
typecheck: ## Static type analysis for the SDK package
	$(TY) check src/relayna benchmarks

# --------------------------------------------------------------------------- #
#  Tests & coverage
# --------------------------------------------------------------------------- #
.PHONY: test
test: ## Run the SDK test suite
	$(PYTEST) tests

.PHONY: test-spooltail
test-spooltail: ## Test using the GitHub-hosted SDK and SPOOLTAIL_TEST_TARGET
	@: "$${SPOOLTAIL_TEST_TARGET:?Set SPOOLTAIL_TEST_TARGET to the local Spooltail gRPC address}"
	$(UV) --isolated --locked --extra dev sh -ec 'relayna-install-spooltail; python -m pytest tests/test_spooltail.py tests/test_spooltail_profiles.py'

.PHONY: coverage
coverage: clean ## Run SDK tests with coverage (require more than 98 %)
	@if [ "$${RELAYNA_TEST_REQUIRE_LIVE:-}" = "1" ]; then \
		: "$${RELAYNA_TEST_AMQP_URL:?Set the disposable RabbitMQ URL for live coverage}"; \
		: "$${RELAYNA_TEST_REDIS_URL:?Set the disposable Redis URL for live coverage}"; \
		: "$${RELAYNA_TEST_SPOOLTAIL_TARGET:?Set the disposable Spooltail gRPC address for live coverage}"; \
		: "$${RELAYNA_TEST_SPOOLTAIL_WS_URL:?Set the disposable Spooltail WebSocket URL for live coverage}"; \
	fi
	$(COVERAGE) run -m pytest tests
	$(COVERAGE) report
	$(COVERAGE) xml

# --------------------------------------------------------------------------- #
#  Snapshot tests
# --------------------------------------------------------------------------- #
.PHONY: snapshots-fix
snapshots-fix: ## Update broken inline snapshots for the SDK suite
	@echo "inline-snapshot plugin not installed; running pytest without snapshot updates"
	$(PYTEST) tests

.PHONY: snapshots-create
snapshots-create: ## Create new inline snapshots for the SDK suite
	@echo "inline-snapshot plugin not installed; running pytest without snapshot creation"
	$(PYTEST) tests

# --------------------------------------------------------------------------- #
#  Security
# --------------------------------------------------------------------------- #
.PHONY: security-sdk security-fs security
security-sdk: ## Audit locked SDK Python dependencies, including optional extras
	@set -eu; \
		requirements=$$(mktemp); \
		trap 'rm -f "$$requirements"' EXIT; \
		uv export --locked --all-extras --no-emit-project --format requirements.txt > "$$requirements"; \
		$(PIP_AUDIT) --require-hashes --disable-pip --requirement "$$requirements"

security-fs: ## Run repository filesystem, secret, and static-analysis checks
	trivy fs --ignorefile .trivyignore.yaml --severity HIGH,CRITICAL --exit-code 1 --skip-dirs .venv --skip-dirs dist --skip-dirs site .
	gitleaks git --redact .
	semgrep scan --config .semgrep.yml --error

security: security-sdk security-fs ## Run local security checks

# --------------------------------------------------------------------------- #
#  Benchmarks
# --------------------------------------------------------------------------- #
BENCHMARK      ?= envelope-serialization
BENCHMARK_ARGS ?=
BENCHMARK_UV   := uv run --extra benchmark

.PHONY: benchmark-list benchmark benchmark-all benchmark-envelopes benchmark-redis-storage
benchmark-list: ## List registered benchmark types
	$(BENCHMARK_UV) python -m benchmarks list

benchmark: ## Run BENCHMARK (default: envelope-serialization); pass options with BENCHMARK_ARGS
	$(BENCHMARK_UV) python -m benchmarks run $(BENCHMARK) $(BENCHMARK_ARGS)

benchmark-all: ## Run every registered benchmark with canonical defaults
	$(BENCHMARK_UV) python -m benchmarks run-all

benchmark-envelopes: ## Benchmark task envelope JSON operations and write the HTML report
	$(MAKE) benchmark BENCHMARK=envelope-serialization

benchmark-redis-storage: ## Benchmark Redis-facing CPU operations and write the HTML report
	$(MAKE) benchmark BENCHMARK=redis-storage-cpu

# --------------------------------------------------------------------------- #
#  Misc
# --------------------------------------------------------------------------- #

.PHONY: clean
clean: ## Remove SDK caches & artefacts
	rm -rf .mypy_cache .ruff_cache .pytest_cache htmlcov coverage.xml
