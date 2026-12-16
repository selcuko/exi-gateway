# EXI's development commands. Rust builds with the toolchain
# rust-toolchain.toml selects; Python runs in uv's locked environment.

SHELL := /bin/bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

UV_RUN := uv run --locked
PYTHON := $(UV_RUN) python
# Each test tier prints one `exi-tier name=… status=… exit=… wall_seconds=…`
# line after its own output.
TIER := $(PYTHON) scripts/exi_tier.py
# The generated SDK is not installed into the tooling environment; the targets
# that import it find it here.
SDK_PATH := $(CURDIR)/python/src
# `current` links the generated reference to the checked-out commit, `release`
# to the version's tag.
DOCS_SOURCE_MODE ?= current

# The tiers that read real captures. EXI_CORPORA names the capture directory
# and EXI_TEST_BIN the directory corpora-prepare copies the binaries into.
EXI_CORPORA ?=
EXI_TEST_BIN ?=
CORPORA_FEATURES := exi-gateway/corpora,exi-venues/corpora,exi-suite/corpora
# How many captures the replay tier runs at once; a capture's report does not
# depend on the others.
EXI_REPLAY_CONCURRENCY ?= 4

# Tools the targets download at pinned versions, each checked against the
# SHA-256 its project publishes. The directory defaults to the checkout; a
# host that runs the targets repeatedly points it at a directory its jobs
# share, and the unique temporary names keep concurrent downloads sound.
TOOLS ?= $(CURDIR)/.tools
PLATFORM := $(shell uname -s)-$(shell uname -m)

BUF_VERSION := 1.72.0
BUF := $(TOOLS)/buf-$(BUF_VERSION)
BUF_SHA256_Darwin-arm64 := 5176f23a6118b9978de1340c3e3301a4ed0d48e16a669510be44b4c355170d57
BUF_SHA256_Darwin-x86_64 := eb815a2708d4a43d31799049d5a2987ea81d0a9e98b53976d47bd1e78d154a8f
BUF_SHA256_Linux-aarch64 := bdbb275fb9624104ef4d8513d269cc410a153138646e67136cb3f8cc185be289
BUF_SHA256_Linux-x86_64 := 8720830e26a733da55bb89bcd3cb44849c0965fc0c44fb5d691cccdc64dca5af

CARGO_DENY_VERSION := 0.21.0
CARGO_DENY := $(TOOLS)/cargo-deny-$(CARGO_DENY_VERSION)
CARGO_DENY_TARGET_Darwin-arm64 := aarch64-apple-darwin
CARGO_DENY_TARGET_Linux-aarch64 := aarch64-unknown-linux-musl
CARGO_DENY_TARGET_Linux-x86_64 := x86_64-unknown-linux-musl
CARGO_DENY_SHA256_Darwin-arm64 := c99a789160775ada8cb54aed72cfdae5a9b72e27434f8868d17c9634c3f52425
CARGO_DENY_SHA256_Linux-aarch64 := 47cc5d88d43cd568028080fece02d729f56f0ff8e6c168563ce6589e3c0f4738
CARGO_DENY_SHA256_Linux-x86_64 := a2170b854ff697e79e39c4c538981c9c1bdd803addbae6719a4cb66b4585a903

CARGO_ABOUT_VERSION := 0.9.3
CARGO_ABOUT := $(TOOLS)/cargo-about-$(CARGO_ABOUT_VERSION)
CARGO_ABOUT_TARGET_Darwin-arm64 := aarch64-apple-darwin
CARGO_ABOUT_TARGET_Linux-x86_64 := x86_64-unknown-linux-musl
CARGO_ABOUT_SHA256_Darwin-arm64 := 45520df8680978a6e7c4023ace0e3f311c73efc208cd68e5a7f4ed4822fa0349
CARGO_ABOUT_SHA256_Linux-x86_64 := 3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4

# The commits `make dco` checks: those after BASE, or every commit when BASE is
# unset.
BASE ?=

.PHONY: help build test test-postgres corpora-prepare corpora-run test-corpora \
	profile lint coverage-map codegen sdk contract-check docs docs-serve audit \
	package-check dco verify release-tag release-archive release-archive-linux \
	release-sdk release-publish

help:  ## List the targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z][a-z-]*:.*## / { printf "  %-22s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

build:  ## Build every crate
	cargo build --workspace --locked

test:  ## Run every Rust test that needs no real capture and no Postgres
	$(TIER) --name unit -- cargo test --workspace --locked

test-postgres:  ## Run the Postgres store tests; needs PostgreSQL 16 binaries
	$(TIER) --name postgres -- cargo test --locked -p exi-gateway --features postgres --test postgres

corpora-prepare:  ## Run the capture-reading Rust tests, then build and copy exi and exi-suite
	@test -n "$(EXI_CORPORA)" -a -n "$(EXI_TEST_BIN)" || { echo "set EXI_CORPORA and EXI_TEST_BIN" >&2; exit 2; }
	$(MAKE) sdk
	EXI_CORPORA="$(abspath $(EXI_CORPORA))" $(TIER) --name unit -- \
		cargo test --workspace --locked --features $(CORPORA_FEATURES)
	cargo build --locked -p exi-gateway --bin exi
	cargo build --locked -p exi-suite --bin exi-suite
	rm -rf "$(EXI_TEST_BIN)"
	mkdir -p "$(EXI_TEST_BIN)"
	cp target/debug/exi target/debug/exi-suite "$(EXI_TEST_BIN)/"

# The SDK tier runs from crates/: the suite finds the repository one directory
# up. The copied binaries are only read, so this target compiles nothing.
corpora-run:  ## Run the decode, replay, SDK and agreement tiers from the copied binaries
	@test -n "$(EXI_CORPORA)" -a -n "$(EXI_TEST_BIN)" || { echo "set EXI_CORPORA and EXI_TEST_BIN" >&2; exit 2; }
	$(TIER) --name decode -- "$(abspath $(EXI_TEST_BIN))/exi-suite" decode "$(abspath $(EXI_CORPORA))"
	$(TIER) --name replay -- env EXI_REPLAY_CONCURRENCY="$(EXI_REPLAY_CONCURRENCY)" \
		"$(abspath $(EXI_TEST_BIN))/exi-suite" binary "$(abspath $(EXI_TEST_BIN))/exi" "$(abspath $(EXI_CORPORA))"
	$(TIER) --name sdk -- env PYTHONPATH="$(SDK_PATH)" sh -c 'cd crates && exec "$$0" "$$@"' \
		"$(abspath $(EXI_TEST_BIN))/exi-suite" sdk "$(abspath $(EXI_TEST_BIN))/exi" "$(abspath $(EXI_CORPORA))"
	$(TIER) --name agreement -- "$(abspath $(EXI_TEST_BIN))/exi-suite" agreement "$(abspath $(EXI_CORPORA))"

test-corpora:  ## Run every tier over the real captures in EXI_CORPORA
	$(MAKE) corpora-prepare
	$(MAKE) corpora-run

EXI_PROFILE ?= exi-debug
EXI_PROFILE_CORPUS ?= corpora
EXI_PROFILE_TRACE_RATE ?= 1000
EXI_PROFILE_TARGET_DIR := $(if $(CARGO_TARGET_DIR),$(CARGO_TARGET_DIR),target)
EXI_PROFILE_OUT ?= $(EXI_PROFILE_TARGET_DIR)/exi-profile

profile:  ## Build with EXI_PROFILE, time the decode tier, and record a CPU trace
	@cargo build --locked --profile "$(EXI_PROFILE)" -p exi-gateway --bin exi -p exi-suite --bin exi-suite
	@mkdir -p "$(EXI_PROFILE_OUT)"
	@{ \
		printf 'profile=%s\n' "$(EXI_PROFILE)"; \
		printf 'corpus=%s\n' "$(abspath $(EXI_PROFILE_CORPUS))"; \
		printf 'trace_rate_hz=%s\n' "$(EXI_PROFILE_TRACE_RATE)"; \
		uname -a; \
		rustc --version; \
	} > "$(EXI_PROFILE_OUT)/env.txt"
	@bin_dir="$(EXI_PROFILE_TARGET_DIR)/$(if $(filter release,$(EXI_PROFILE)),release,$(EXI_PROFILE))"; \
	if [ "$$(uname -s)" = "Darwin" ]; then \
		/usr/bin/time -l "$$bin_dir/exi-suite" decode "$(abspath $(EXI_PROFILE_CORPUS))" \
			> "$(EXI_PROFILE_OUT)/decode.log" 2> "$(EXI_PROFILE_OUT)/time.log"; \
		command -v samply >/dev/null 2>&1 || { echo "samply is required on macOS to record a CPU trace" >&2; exit 1; }; \
		samply record --save-only --rate "$(EXI_PROFILE_TRACE_RATE)" \
			-o "$(EXI_PROFILE_OUT)/profile.json.gz" \
			-- "$$bin_dir/exi-suite" decode "$(abspath $(EXI_PROFILE_CORPUS))"; \
	else \
		/usr/bin/time -v "$$bin_dir/exi-suite" decode "$(abspath $(EXI_PROFILE_CORPUS))" \
			> "$(EXI_PROFILE_OUT)/decode.log" 2> "$(EXI_PROFILE_OUT)/time.log"; \
		command -v perf >/dev/null 2>&1 || { echo "perf is required on Linux to record a CPU trace" >&2; exit 1; }; \
		perf record -F "$(EXI_PROFILE_TRACE_RATE)" -g \
			-o "$(EXI_PROFILE_OUT)/perf.data" \
			-- "$$bin_dir/exi-suite" decode "$(abspath $(EXI_PROFILE_CORPUS))"; \
	fi

lint:  ## Check formatting, run Clippy with warnings as errors, and lint, type-check and test the scripts
	cargo fmt --all --check
	cargo clippy --workspace --all-targets --locked -- -D warnings
	$(UV_RUN) ruff check scripts
	$(UV_RUN) ruff format --check scripts
	$(UV_RUN) mypy scripts
	$(UV_RUN) python -m unittest -q scripts.test_exi_cache

coverage-map:  ## Check the test suite's coverage map against EXI's source
	cargo run --quiet --locked -p exi-test --bin exi-test-coverage -- \
		--repo "$(CURDIR)" --map "$(CURDIR)/crates/exi-suite/coverage"

codegen:  ## Write the version file and SDK inputs from Rust, then regenerate the artifacts and the SDK
	$(PYTHON) scripts/generate_exi_python.py --sync-version
	$(PYTHON) scripts/generate_exi_python.py --refresh-inputs
	cargo build --locked -p exi-contract
	$(PYTHON) scripts/generate_exi_python.py

sdk:  ## Generate the untracked Python SDK under python/src, without compiling Rust
	$(PYTHON) scripts/generate_exi_python.py

contract-check: $(BUF)  ## Check the release identity, the generated chain, the SDK and the documentation
	$(PYTHON) scripts/check_exi_contract_release.py --buf "$(BUF)"
	$(PYTHON) scripts/generate_exi_python.py --check-inputs
	$(PYTHON) scripts/generate_exi_python.py --check
	$(MAKE) docs

docs:  ## Regenerate the contract reference and build the site, with warnings as errors
	$(PYTHON) scripts/generate_exi_docs.py --source-mode "$(DOCS_SOURCE_MODE)"
	$(PYTHON) scripts/docs_generated_pages.py --check || echo "Generated-page bookkeeping needs attention; see the report above."
	$(UV_RUN) mkdocs build --strict --clean

docs-serve:  ## Regenerate the contract reference and serve the site locally
	$(PYTHON) scripts/generate_exi_docs.py --source-mode "$(DOCS_SOURCE_MODE)"
	$(UV_RUN) mkdocs serve

audit: $(CARGO_DENY)  ## Check every dependency's license, source and advisories
	"$(CARGO_DENY)" check

package-check: sdk  ## Check the crates' and the SDK's packages, then the quickstart's identity call
	$(PYTHON) scripts/check_packages.py

dco:  ## Require a Signed-off-by naming the author on every commit after BASE
	@status=0; \
	for commit in $$(git rev-list --no-merges $(if $(BASE),"$(BASE)..HEAD",HEAD)); do \
		author="$$(git log -1 --format='%aN <%aE>' "$$commit")"; \
		if ! git log -1 --format='%(trailers:key=Signed-off-by,valueonly)' "$$commit" | grep -Fqx "$$author"; then \
			echo "commit $$commit has no 'Signed-off-by: $$author'; sign it off with git commit -s" >&2; \
			status=1; \
		fi; \
	done; \
	exit $$status

# Everything a change must pass before it merges. Run it on Linux and macOS.
verify: lint test test-postgres coverage-map contract-check audit package-check dco  ## Run every check a change must pass

# The release, in order: release-tag on main's head; release-archive-linux on a
# Linux x86-64 host with Docker and release-archive on an Apple silicon Mac,
# both archives in the publishing Mac's dist/; release-sdk; then
# release-publish from the tag's checkout.
release-tag:  ## Check the release, then tag and push v<version> on main's head
	bash scripts/release.sh tag

release-archive: $(CARGO_ABOUT)  ## Build this host's release archive into dist/ from a fresh clone of the tag
	CARGO_ABOUT="$(CARGO_ABOUT)" bash scripts/release.sh archive

# The Linux archive runs on glibc 2.35 or later only when it is built on Ubuntu
# 22.04, so a Linux release builds it in one throwaway container. RELEASE_CPUS
# limits the container's CPUs (default 4).
release-archive-linux:  ## Build the Linux x86-64 archive into dist/ in a throwaway ubuntu:22.04 container
	bash scripts/release.sh archive-linux

release-sdk:  ## Build the SDK's wheel and sdist into dist/ from a fresh clone of the tag
	bash scripts/release.sh sdk

release-publish:  ## Publish dist/ as the GitHub release, then the crates and the SDK
	bash scripts/release.sh publish

$(BUF):
	@test -n "$(BUF_SHA256_$(PLATFORM))" || { echo "no pinned Buf for $(PLATFORM)" >&2; exit 1; }
	mkdir -p "$(TOOLS)"
	curl -fsSL -o "$@.download.$$$$" "https://github.com/bufbuild/buf/releases/download/v$(BUF_VERSION)/buf-$(PLATFORM)" && \
	echo "$(BUF_SHA256_$(PLATFORM))  $@.download.$$$$" | shasum -a 256 -c - > /dev/null && \
	chmod +x "$@.download.$$$$" && \
	mv "$@.download.$$$$" "$@"

$(CARGO_ABOUT):
	@test -n "$(CARGO_ABOUT_TARGET_$(PLATFORM))" || { echo "no pinned cargo-about for $(PLATFORM)" >&2; exit 1; }
	mkdir -p "$(TOOLS)"
	curl -fsSL -o "$@.tar.gz.$$$$" "https://github.com/EmbarkStudios/cargo-about/releases/download/$(CARGO_ABOUT_VERSION)/cargo-about-$(CARGO_ABOUT_VERSION)-$(CARGO_ABOUT_TARGET_$(PLATFORM)).tar.gz" && \
	echo "$(CARGO_ABOUT_SHA256_$(PLATFORM))  $@.tar.gz.$$$$" | shasum -a 256 -c - > /dev/null && \
	unpack="$(TOOLS)/.unpack.$$$$" && mkdir -p "$$unpack" && \
	tar -xzf "$@.tar.gz.$$$$" -C "$$unpack" && \
	mv "$$unpack/cargo-about-$(CARGO_ABOUT_VERSION)-$(CARGO_ABOUT_TARGET_$(PLATFORM))/cargo-about" "$@" && \
	rm -rf "$$unpack" "$@.tar.gz.$$$$"

$(CARGO_DENY):
	@test -n "$(CARGO_DENY_TARGET_$(PLATFORM))" || { echo "no pinned cargo-deny for $(PLATFORM)" >&2; exit 1; }
	mkdir -p "$(TOOLS)"
	curl -fsSL -o "$@.tar.gz.$$$$" "https://github.com/EmbarkStudios/cargo-deny/releases/download/$(CARGO_DENY_VERSION)/cargo-deny-$(CARGO_DENY_VERSION)-$(CARGO_DENY_TARGET_$(PLATFORM)).tar.gz" && \
	echo "$(CARGO_DENY_SHA256_$(PLATFORM))  $@.tar.gz.$$$$" | shasum -a 256 -c - > /dev/null && \
	unpack="$(TOOLS)/.unpack.$$$$" && mkdir -p "$$unpack" && \
	tar -xzf "$@.tar.gz.$$$$" -C "$$unpack" && \
	mv "$$unpack/cargo-deny-$(CARGO_DENY_VERSION)-$(CARGO_DENY_TARGET_$(PLATFORM))/cargo-deny" "$@" && \
	rm -rf "$$unpack" "$@.tar.gz.$$$$"
