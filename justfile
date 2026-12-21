set quiet
set shell := ['bash', '-euo', 'pipefail', '-c']
set script-interpreter := ['bash', '-euo', 'pipefail']

py := "uv run --no-sync"
py_root := "uv run --project crates/transferred-py --no-sync"

# List available recipes.
[private]
default:
    just --list --unsorted

# Full gate: Rust + Python + stub drift.
check: rust-check python-check stubs-check

# Integration tests, gated behind each crate's `integration` feature. Needs Docker.
check-integration:
    cargo test -p transferred-postgres --features integration

# ============================================================================
# Rust
# ============================================================================

# Full Rust gate: fmt, clippy, tests, license and source audit.
[group('rust')]
rust-check: fmt clippy cargo-test deny

# Format in place. Auto-fixes locally; CI fails if anything changed.
[group('rust')]
fmt:
    cargo fmt --all
    if [ -n "${CI:-}" ]; then git diff --exit-code -- '*.rs'; fi

# Avoid `--all-features`: pyo3 `extension-module` breaks linkage outside maturin.

# Lint with clippy and rustdoc, deny warnings. Enables `integration` so gated test targets are linted too.
[group('rust')]
clippy:
    cargo clippy --workspace --tests \
        --features transferred-postgres/integration -- -D warnings
    cargo doc --workspace --no-deps --config 'build.warnings="deny"'

# Run Rust tests.
[group('rust')]
cargo-test:
    cargo test --workspace

# Install cargo-deny for supply chain audits.
[group('rust')]
deny-install:
    cargo install cargo-deny --locked

# Audit licenses, bans and sources against `deny.toml`.
[group('rust')]
deny: deny-install
    cargo deny --locked check bans licenses sources

# Audit RUSTSEC advisories. Runs weekly in CI, off the PR gate: a new advisory is not the PR's fault.
[group('rust')]
advisories: deny-install
    cargo deny --locked check advisories

# ============================================================================
# Stubs (Rust-generated, Python-consumed)
# ============================================================================

# Fail if regen changes the current on-disk stub.
[group('stubs')]
[script]
stubs-check:
    stub="crates/transferred-py/python/transferred/_native.pyi"
    cp "$stub" "$stub.bak"
    trap 'rm -f "$stub.bak"' EXIT

    just stubs

    if ! diff -q "$stub.bak" "$stub" >/dev/null; then
        echo "stub drift — regenerated stub differs, commit the update:"
        diff "$stub.bak" "$stub" || true
        exit 1
    fi

# Regenerate `_native.pyi` from PyO3 introspection data.
[group('stubs')]
[working-directory('crates/transferred-py')]
stubs: python-setup
    {{ py }} maturin generate-stubs --quiet --out python

# ============================================================================
# Python
# ============================================================================

# Full Python gate: lint, types, tests.
[group('python')]
python-check: ruff wps ty pytest

# Provision venv + build extension. Other Python targets depend on this.
[group('python')]
[working-directory('crates/transferred-py')]
python-setup:
    uv sync --group dev
    {{ py }} maturin develop --uv

# Lint + format Python sources. Auto-fixes locally; CI fails if anything changed.
[group('python')]
[working-directory('crates/transferred-py')]
ruff: python-setup
    {{ py }} ruff format . ../../examples ../../perf ../../.github
    {{ py }} ruff check . ../../examples ../../perf ../../.github
    if [ -n "${CI:-}" ]; then git -C ../.. diff --exit-code -- '*.py'; fi

# Lint with wemake-python-styleguide. `WPS` rules only — see `.flake8`.
[group('python')]
wps: python-setup
    {{ py_root }} flake8 .

# Type-check Python sources against the auto-generated `_native` stubs.
[group('python')]
[working-directory('crates/transferred-py')]
ty: python-setup
    {{ py }} ty check . ../../.github

# Run pytest. Same entry point for local + CI.
[group('python')]
[working-directory('crates/transferred-py')]
pytest: python-setup
    {{ py }} pytest

# Rebuild extension in release mode. Use for benchmarks / perf testing.
[group('python')]
[working-directory('crates/transferred-py')]
python-dev-build *extra:
    uv sync --group dev {{ extra }}
    {{ py }} maturin develop --uv --release

# ============================================================================
# Coverage
# ============================================================================

# Install cargo-llvm-cov, which instruments the workspace crates for coverage.
[group('coverage')]
llvm-cov-install:
    cargo install cargo-llvm-cov --locked

# Rust coverage from the Rust suites, unit and integration. Needs Docker.
[group('coverage')]
[script]
coverage-rust: llvm-cov-install
    eval "$(cargo llvm-cov show-env --sh)"
    cargo llvm-cov clean --profraw-only

    cargo test --workspace
    cargo test -p transferred-postgres --features integration
    cargo llvm-cov report --lcov --output-path coverage-rust.lcov

# Rust and Python coverage from pytest, which reaches Rust through the extension module.
[group('coverage')]
[script]
coverage-python: llvm-cov-install
    eval "$(cargo llvm-cov show-env --sh)"
    cargo llvm-cov clean --profraw-only

    (
        cd crates/transferred-py
        uv sync --group dev --group coverage
        {{ py }} maturin develop --uv
        {{ py }} pytest --cov=transferred --cov-report=xml:../../coverage-python.xml
    )

    cargo llvm-cov report --lcov --output-path coverage-python.lcov

# ============================================================================
# Performance
# ============================================================================

# `check`, `ruff`, `ty` and `pytest` undo the release build by installing debug — don't run them while perfing.

# Run perf workloads against duckdb. Forces a release-mode build — debug builds skew numbers. Needs Docker.
[group('perf')]
perf: (python-dev-build '--group' 'perf')
    {{ py_root }} python -m perf.run

# Same, with dlt's four legs. Minutes each, so they stay out of the quick loop.
[group('perf')]
perf-full: (python-dev-build '--group' 'perf')
    PERF_DLT=1 {{ py_root }} python -m perf.run

# A/B our legs across published releases — `PERF_VERSIONS=0.1.1,0.1.2 just perf-versions`.
[group('perf')]
perf-versions: (python-dev-build '--group' 'perf')
    {{ py_root }} python -m perf.versions

# Types each engine's Postgres target lands. Scale-independent — `PERF_ROW_NUM=100000 just fidelity`.
[group('perf')]
fidelity: (python-dev-build '--group' 'perf')
    {{ py_root }} python -m perf.fidelity

# Profile one workload's on-CPU time. macOS only. `just profile parquet_to_postgres`.
[group('perf')]
[macos]
profile workload: (python-dev-build '--group' 'perf')
    crates/transferred-py/.venv/bin/python -m perf.profile "{{ workload }}"

# ============================================================================
# Release
# ============================================================================

# Refresh Cargo.lock after manually editing `version = ...` in Cargo.toml.
[group('release')]
bump-lock:
    cargo update -p transferred-core -p transferred-files -p transferred-postgres -p transferred-py

# Pre-release validation before the version bump.
[group('release')]
pre-release: check check-integration examples

# Pass `-f` to move an existing tag to the current commit, to re-cut a version that failed before publish.

# Cut and push annotated tag `vX.Y.Z` matching the workspace version. `release.yml` rejects tags off main.
[group('release')]
[script]
release-tag *flags:
    version=$(cargo metadata --no-deps --format-version 1 \
        | jq -r '.packages[] | select(.name=="transferred-core") | .version')

    python3 .github/release_notes.py --check "v$version"
    python3 .github/release_notes.py "v$version" | git tag {{ flags }} -a "v$version" --cleanup=verbatim -F -
    git push {{ flags }} origin "v$version"

# Check validity of every examples/*.py against the current build. Needs Docker for Postgres.
[group('release')]
[script]
examples: python-setup
    docker run -d --rm --name transferred_examples -p 5432:5432 \
        -e POSTGRES_PASSWORD=pw imresamu/postgis:18-3.6 >/dev/null
    trap 'docker stop transferred_examples >/dev/null' EXIT
    until docker exec transferred_examples pg_isready -q; do sleep 1; done

    for file in examples/*.py; do
        if out=$(cd examples && \
            uv run --python ../crates/transferred-py/.venv \
                --with pyarrow --with polars --with pydantic \
                python "$(basename "$file")" 2>&1); then
            echo "ok $file"
        else
            echo "fail $file"
            echo "$out"
            exit 1
        fi
    done
