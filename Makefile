PY := cd crates/transferred-py && uv run --no-sync
PY_ROOT := uv run --project crates/transferred-py --no-sync

# Full gate: Rust + Python + stub drift.
.PHONY: check
check: rust-check python-check stubs-check

# Integration tests, gated behind each crate's `integration` feature. Needs Docker.
.PHONY: check-integration
check-integration:
	@cargo test -p transferred-postgres --features integration



# ============================================================================
# Rust
# ============================================================================

# Full Rust gate: fmt, clippy, tests, license and source audit.
.PHONY: rust-check
rust-check: fmt clippy cargo-test deny

# Format in place. Auto-fixes locally; CI fails if anything changed.
.PHONY: fmt
fmt:
	@cargo fmt --all
	@if [ -n "$$CI" ]; then git diff --exit-code -- '*.rs'; fi

# Lint with clippy and rustdoc, deny warnings. Enables `integration` so gated test targets are linted too.
# Avoid `--all-features`: pyo3 `extension-module` breaks linkage outside maturin.
.PHONY: clippy
clippy:
	@cargo clippy --workspace --tests \
		--features transferred-postgres/integration -- -D warnings
	@cargo doc --workspace --no-deps --config 'build.warnings="deny"'

# Run Rust tests.
.PHONY: cargo-test
cargo-test:
	@cargo test --workspace

# Install cargo-deny for supply chain audits.
.PHONY: deny-install
deny-install:
	@cargo install cargo-deny --locked

# Audit licenses, bans and sources against `deny.toml`.
.PHONY: deny
deny: deny-install
	@cargo deny --locked check bans licenses sources

# Audit RUSTSEC advisories. Runs weekly in CI, off the PR gate: a new advisory is not the PR's fault.
.PHONY: advisories
advisories: deny-install
	@cargo deny --locked check advisories



# ============================================================================
# Stubs (Rust-generated, Python-consumed)
# ============================================================================

# Fail if regen changes the current on-disk stub
.PHONY: stubs-check
stubs-check: STUB_PYI := crates/transferred-py/python/transferred/_native.pyi
stubs-check:
	@cp $(STUB_PYI) $(STUB_PYI).bak
	@$(MAKE) -s stubs
	@if ! diff -q $(STUB_PYI).bak $(STUB_PYI) >/dev/null; then \
		echo "stub drift — regenerated stub differs, commit the update:"; \
		diff $(STUB_PYI).bak $(STUB_PYI) || true; \
		rm -f $(STUB_PYI).bak; exit 1; \
	fi
	@rm -f $(STUB_PYI).bak

# Regenerate `_native.pyi` from PyO3 introspection data.
.PHONY: stubs
stubs: python-setup
	@$(PY) maturin generate-stubs --quiet --out python


# ============================================================================
# Python
# ============================================================================

# Full Python gate: lint, types, tests.
.PHONY: python-check
python-check: ruff wps ty pytest

# Provision venv + build extension. Other Python targets depend on this.
.PHONY: python-setup
python-setup:
	@cd crates/transferred-py && \
		uv sync --group dev && \
		uv run --no-sync maturin develop --uv

# Lint + format Python sources. Auto-fixes locally; CI fails if anything changed.
.PHONY: ruff
ruff: python-setup
	@$(PY) ruff format . ../../examples ../../perf ../../.github
	@$(PY) ruff check . ../../examples ../../perf ../../.github
	@if [ -n "$$CI" ]; then git diff --exit-code -- '*.py'; fi

# Lint with wemake-python-styleguide. `WPS` rules only — see `.flake8`.
.PHONY: wps
wps: python-setup
	@$(PY_ROOT) flake8 .

# Type-check Python sources against the auto-generated `_native` stubs.
.PHONY: ty
ty: python-setup
	@$(PY) ty check . ../../.github

# Run pytest. Same entry point for local + CI.
.PHONY: pytest
pytest: python-setup
	@$(PY) pytest

# Dependency groups synced before a Python build. `perf` widens it with its baselines.
PYTHON_GROUPS := --group dev

# Rebuild extension in release mode. Use for benchmarks / perf testing.
.PHONY: python-dev-build
python-dev-build:
		@cd crates/transferred-py && \
			uv sync $(PYTHON_GROUPS) && \
			uv run --no-sync maturin develop --uv --release



# ============================================================================
# Coverage
# ============================================================================


# Install cargo-llvm-cov, which instruments the workspace crates for coverage.
.PHONY: llvm-cov-install
llvm-cov-install:
	@cargo install cargo-llvm-cov --locked

# Rust coverage from the Rust suites, unit and integration. Needs Docker.
.PHONY: coverage-rust
coverage-rust: llvm-cov-install
	@eval "$$(cargo llvm-cov show-env --sh)" && \
		cargo llvm-cov clean --profraw-only && \
		cargo test --workspace && \
		cargo test -p transferred-postgres --features integration && \
		cargo llvm-cov report --lcov --output-path coverage-rust.lcov

# Rust and Python coverage from pytest, which reaches Rust through the extension module.
.PHONY: coverage-python
coverage-python: llvm-cov-install
	@eval "$$(cargo llvm-cov show-env --sh)" && \
		cargo llvm-cov clean --profraw-only && \
		cd crates/transferred-py && \
		uv sync --group dev --group coverage && \
		uv run --no-sync maturin develop --uv && \
		uv run --no-sync pytest --cov=transferred --cov-report=xml:../../coverage-python.xml && \
		cd ../.. && \
		cargo llvm-cov report --lcov --output-path coverage-python.lcov



# ============================================================================
# Performance
# ============================================================================

# Run perf workloads against duckdb. Forces a release-mode build — debug builds skew numbers. Needs Docker.
# `check`, `ruff`, `ty` and `pytest` undo that by installing debug, don't run them while perfing.
.PHONY: perf
perf: PYTHON_GROUPS := --group dev --group perf
perf: python-dev-build
	@$(PY_ROOT) python -m perf.run

# Same, with dlt's four legs. Minutes each, so they stay out of the quick loop.
.PHONY: perf-full
perf-full: export PERF_DLT := 1
perf-full: perf

# A/B our legs across published releases — `PERF_VERSIONS=0.1.1,0.1.2 make perf-versions`.
.PHONY: perf-versions
perf-versions: PYTHON_GROUPS := --group dev --group perf
perf-versions: python-dev-build
	@$(PY_ROOT) python -m perf.versions

# Types each engine's Postgres target lands. Scale-independent — `PERF_ROW_NUM=100000 make fidelity`.
.PHONY: fidelity
fidelity: PYTHON_GROUPS := --group dev --group perf
fidelity: python-dev-build
	@$(PY_ROOT) python -m perf.fidelity

# Profile one workload's on-CPU time. macOS only. `make profile WORKLOAD=parquet_to_postgres`.
.PHONY: profile
profile: PYTHON_GROUPS := --group dev --group perf
profile: python-dev-build
	@crates/transferred-py/.venv/bin/python -m perf.profile $(WORKLOAD)



# ============================================================================
# Release
# ============================================================================

# Read workspace version from cargo metadata.
VERSION := $(shell cargo metadata --no-deps --format-version 1 \
	| jq -r '.packages[] | select(.name=="transferred-core") | .version')

# Refresh Cargo.lock after manually editing `version = ...` in Cargo.toml.
.PHONY: bump-lock
bump-lock:
	@cargo update -p transferred-core -p transferred-files -p transferred-postgres -p transferred-py

# Pre-release validation before the version bump.
.PHONY: pre-release
pre-release: check check-integration examples

# Cut and push annotated tag `vX.Y.Z` matching the workspace version. `release.yml` rejects tags off main.
.PHONY: release-tag
release-tag:
	@python3 .github/release_notes.py --check "v$(VERSION)"
	@python3 .github/release_notes.py "v$(VERSION)" | git tag -a "v$(VERSION)" --cleanup=verbatim -F -
	@git push origin "v$(VERSION)"

# Move tag `vX.Y.Z` to the current commit. Use to re-cut a version that failed before publish.
.PHONY: release-retag
release-retag:
	@python3 .github/release_notes.py --check "v$(VERSION)"
	@python3 .github/release_notes.py "v$(VERSION)" | git tag -fa "v$(VERSION)" --cleanup=verbatim -F -
	@git push -f origin "v$(VERSION)"

# Check validity of every examples/*.py against the current build. Needs Docker for Postgres.
.PHONY: examples
examples: python-setup
	@set -e; \
	docker run -d --rm --name transferred_examples -p 5432:5432 \
		-e POSTGRES_PASSWORD=pw imresamu/postgis:18-3.6 >/dev/null; \
	trap 'docker stop transferred_examples >/dev/null' EXIT; \
	until docker exec transferred_examples pg_isready -q; do sleep 1; done; \
	for file in examples/*.py; do \
		out=$$( (cd examples && \
			uv run --python ../crates/transferred-py/.venv \
				--with pyarrow --with polars --with pydantic \
				python "$$(basename $$file)") 2>&1 ) \
			&& echo "ok $$file" \
			|| { echo "fail $$file"; echo "$$out"; exit 1; }; \
	done
