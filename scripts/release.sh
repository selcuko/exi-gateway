#!/usr/bin/env bash
# The release steps, run by a maintainer through `make release-*`:
#
#   release.sh check          validate the version, tag state and changelog
#                             without writing a tag
#   release.sh tag            tag the workspace version on main's head
#   release.sh archive        build this host's archive into dist/ from the tag
#   release.sh archive-linux  build the Linux x86-64 archive with `archive` in
#                             one throwaway ubuntu:22.04 container
#   release.sh sdk            build the SDK's wheel and sdist into dist/ from
#                             the tag
#   release.sh publish        publish dist/ as the GitHub release, then the
#                             crates and the SDK
#
# Each step can be run again after a failure: a tag that already names main's
# head is reused, an asset or package that already exists with the same bytes
# is skipped, and one that exists with other bytes stops the step.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DIST="$ROOT/dist"
PUBLISHED_CRATES="exi-syntax exi-contract"
TARGETS="x86_64-unknown-linux-gnu aarch64-apple-darwin"
# The Linux archive is built on Ubuntu 22.04, pinned by digest, so it runs on
# any system with glibc 2.35 or later, OpenSSL 3 and CA certificates: EXI
# links the system OpenSSL through native-tls. The symbol-version ceilings and
# the libraries the binaries may need hold that for later systems too.
BUILD_IMAGE="ubuntu:22.04@sha256:b000e69a50ff940390233025e7a337fb8469b509e2334fa4d018ac30f3e18cdb"
GLIBC_CEILING="GLIBC_2.35"
OPENSSL_CEILING="OPENSSL_3.0.0"
LINUX_NEEDED="ld-linux-x86-64.so.2 libc.so.6 libcrypto.so.3 libgcc_s.so.1 libm.so.6 libssl.so.3"
RUSTUP_INIT_URL="https://static.rust-lang.org/rustup/archive/1.29.1/x86_64-unknown-linux-gnu/rustup-init"
RUSTUP_INIT_SHA256="dda7234360b7f578ca8b0ddcb80145646fa61a67c1720a5abc7051b35c9fcb71"
# The CPUs the build container may use, so the host keeps serving.
RELEASE_CPUS="${RELEASE_CPUS:-4}"
# One temporary directory per run, removed when the script exits.
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

fail() {
    echo "release: $*" >&2
    exit 1
}

toml_value() {
    (cd "$ROOT" && uv run --quiet --locked python -c "
import tomllib
value = tomllib.load(open('Cargo.toml', 'rb'))
for key in '$1'.split('.'):
    value = value[key]
print(value)
")
}

version="$(awk '
    /^\[workspace\.package\]$/ { inside = 1; next }
    /^\[/ { inside = 0 }
    inside && /^version = / { gsub(/"/, "", $3); print $3; exit }
' "$ROOT/Cargo.toml")"
[ -n "$version" ] || fail "Cargo.toml declares no [workspace.package] version"
tag="v$version"

require_versions() {
    local syntax sdk
    syntax="$(toml_value workspace.dependencies.exi-syntax.version)"
    [ "$syntax" = "=$version" ] || fail "the exi-syntax requirement is $syntax; the workspace version is $version"
    (cd "$ROOT" && make --no-print-directory sdk > /dev/null)
    sdk="$(cd "$ROOT" && PYTHONPATH=python/src uv run --quiet --locked --extra exi python -c 'import exi.contract; print(exi.contract.SDK_PACKAGE_VERSION)')"
    [ "$sdk" = "$version" ] || fail "the SDK version is $sdk; the workspace version is $version"
}

require_clean() {
    [ -z "$(git -C "$ROOT" status --porcelain)" ] || fail "the checkout has uncommitted changes"
}

# A fresh clone of the tag, so a build reads only what the tag holds.
clone_tag() {
    git -C "$ROOT" rev-parse --verify --quiet "refs/tags/$tag" > /dev/null || fail "$tag does not exist; run make release-tag"
    git clone --quiet --depth 1 --branch "$tag" "file://$ROOT" "$1"
}

step_tag() {
    require_clean
    git -C "$ROOT" fetch --quiet origin main
    local head main
    head="$(git -C "$ROOT" rev-parse HEAD)"
    main="$(git -C "$ROOT" rev-parse origin/main)"
    [ "$head" = "$main" ] || fail "HEAD is $head; origin/main is $main"
    require_versions
    if git -C "$ROOT" rev-parse --verify --quiet "refs/tags/$tag" > /dev/null; then
        [ "$(git -C "$ROOT" rev-list -n 1 "$tag")" = "$head" ] || fail "$tag names another commit"
        echo "$tag already names HEAD; the release resumes from it"
    else
        (cd "$ROOT" && make --no-print-directory contract-check)
        local notes
        notes="$WORK/notes"
        awk -v heading="## $version" '
            $0 == heading || index($0, heading " ") == 1 { inside = 1; next }
            inside && /^## / { exit }
            inside { print }
        ' "$ROOT/docs/changelog.md" > "$notes"
        [ -s "$notes" ] || fail "docs/changelog.md has no section for $version"
        git -C "$ROOT" tag --annotate "$tag" --file "$notes"
    fi
    git -C "$ROOT" push origin "refs/tags/$tag"
}

# Validate what the tag step needs without writing or pushing a tag. The
# release workflow runs it before a dry run and before the real tag.
step_check() {
    require_clean
    git -C "$ROOT" fetch --quiet origin main
    local head main notes
    head="$(git -C "$ROOT" rev-parse HEAD)"
    main="$(git -C "$ROOT" rev-parse origin/main)"
    [ "$head" = "$main" ] || fail "HEAD is $head; origin/main is $main"
    require_versions
    notes="$WORK/check-notes"
    awk -v heading="## $version" '
        $0 == heading || index($0, heading " ") == 1 { inside = 1; next }
        inside && /^## / { exit }
        inside { print }
    ' "$ROOT/docs/changelog.md" > "$notes"
    [ -s "$notes" ] || fail "docs/changelog.md has no section for $version"
    if git -C "$ROOT" rev-parse --verify --quiet "refs/tags/$tag" > /dev/null; then
        [ "$(git -C "$ROOT" rev-list -n 1 "$tag")" = "$head" ] || fail "$tag names another commit"
    else
        (cd "$ROOT" && make --no-print-directory contract-check)
    fi
    echo "$tag is ready to tag at $head"
}

# The highest version of a symbol family the binaries need, such as GLIBC_.
highest_version() {
    local family="$1"
    shift
    objdump -T "$@" | grep -o "${family}[0-9][0-9.]*" | sort -u -V | tail -n 1
}

# Refuse Linux binaries that would not load on the systems the archive names:
# a glibc or OpenSSL symbol version above the ceiling, a library outside the
# expected set, or a library this host cannot resolve.
check_linux_binaries() {
    local glibc openssl needed library
    glibc="$(highest_version GLIBC_ "$@")"
    echo "highest glibc symbol version the binaries need: $glibc"
    [ "$(printf '%s\n' "$glibc" "$GLIBC_CEILING" | sort -V | tail -n 1)" = "$GLIBC_CEILING" ] ||
        fail "the binaries need $glibc, above $GLIBC_CEILING"
    openssl="$(highest_version OPENSSL_ "$@")"
    echo "highest OpenSSL symbol version the binaries need: ${openssl:-none}"
    if [ -n "$openssl" ]; then
        [ "$(printf '%s\n' "$openssl" "$OPENSSL_CEILING" | sort -V | tail -n 1)" = "$OPENSSL_CEILING" ] ||
            fail "the binaries need $openssl, above $OPENSSL_CEILING"
    fi
    needed="$(objdump -p "$@" | awk '$1 == "NEEDED" { print $2 }' | sort -u)"
    echo "libraries the binaries need: $(echo "$needed" | tr '\n' ' ')"
    for library in $needed; do
        case " $LINUX_NEEDED " in
            *" $library "*) ;;
            *) fail "the binaries need $library, which is not one of: $LINUX_NEEDED" ;;
        esac
    done
    if ldd "$@" | grep -F "not found"; then
        fail "ldd cannot resolve a library the binaries need"
    fi
}

step_archive() {
    local work="$WORK" target name epoch files stamp glibc
    clone_tag "$work/src"
    cd "$work/src"
    target="$(rustc -vV | sed -n 's/^host: //p')"
    case " $TARGETS " in
        *" $target "*) ;;
        *) fail "this host builds $target; a release archive is built for one of:$TARGETS" ;;
    esac
    EXI_GIT_SHA="$(git rev-parse HEAD)" cargo build --locked --profile release \
        -p exi-gateway --bin exi --bin exi-healthcheck
    "$CARGO_ABOUT" generate --manifest-path crates/exi-gateway/Cargo.toml about.hbs > THIRD-PARTY-LICENSES.html
    name="exi-$version-$target"
    mkdir -p "$work/$name/bin"
    cp target/release/exi target/release/exi-healthcheck "$work/$name/bin/"
    cp LICENSE-MIT LICENSE-APACHE README.md THIRD-PARTY-LICENSES.html "$work/$name/"
    # The archive's bytes depend only on its files: a fixed order, owner and
    # time, and gzip without a name or time stamp.
    epoch="$(git log -1 --format=%ct)"
    cd "$work"
    files="$(find "$name" -type f | LC_ALL=C sort)"
    if [ "$(uname -s)" = Linux ]; then
        # shellcheck disable=SC2086
        tar --mtime="@$epoch" --owner=0 --group=0 --numeric-owner -cf - $files | gzip -n > "$name.tar.gz"
    else
        stamp="$(date -u -r "$epoch" +%Y%m%d%H%M.%S)"
        # shellcheck disable=SC2086
        TZ=UTC touch -t "$stamp" $files
        # shellcheck disable=SC2086
        tar --uid 0 --gid 0 --uname "" --gname "" -cf - $files | gzip -n > "$name.tar.gz"
    fi
    # The build identity must state the release version, the tag's commit and
    # this host's target triple.
    local identity commit
    commit="$(git -C "$work/src" rev-parse HEAD)"
    identity="$("$work/$name/bin/exi-healthcheck" --print-build-identity)"
    echo "$identity"
    for expected in "\"$version\"" "\"$commit\"" "\"$target\""; do
        grep -Fq "$expected" <<< "$identity" || fail "the build identity does not state $expected"
    done
    if [ "$(uname -s)" = Linux ]; then
        check_linux_binaries "$work/$name/bin/exi" "$work/$name/bin/exi-healthcheck"
    else
        echo "highest glibc symbol version the binaries need: none ($target)"
    fi
    mkdir -p "$DIST"
    cp "$name.tar.gz" "$DIST/"
    echo "wrote dist/$name.tar.gz"
}

# One throwaway container per release, limited to RELEASE_CPUS and removed by
# its exact id. It installs the toolchain rust-toolchain.toml names, clones
# this checkout, and runs `make release-archive` there, whose checks include
# ldd in the same container. The archive is copied into this host's dist/.
step_archive_linux() {
    command -v docker > /dev/null || fail "release-archive-linux needs docker"
    git -C "$ROOT" rev-parse --verify --quiet "refs/tags/$tag" > /dev/null || fail "$tag does not exist; run make release-tag"
    mkdir -p "$DIST"
    local cidfile="$WORK/container.id" status=0
    docker run --cidfile "$cidfile" --platform linux/amd64 --cpus "$RELEASE_CPUS" \
        --volume "$ROOT:/src:ro" --volume "$DIST:/out" \
        --env HOST_UID="$(id -u)" --env HOST_GID="$(id -g)" \
        --env RUSTUP_INIT_URL="$RUSTUP_INIT_URL" --env RUSTUP_INIT_SHA256="$RUSTUP_INIT_SHA256" \
        --env TAG="$tag" \
        "$BUILD_IMAGE" bash -euo pipefail -c '
            export DEBIAN_FRONTEND=noninteractive
            apt-get update -qq
            apt-get install -qq --yes --no-install-recommends \
                build-essential pkg-config libssl-dev ca-certificates curl git > /dev/null
            curl -fsSL -o /tmp/rustup-init "$RUSTUP_INIT_URL"
            echo "$RUSTUP_INIT_SHA256  /tmp/rustup-init" | sha256sum -c - > /dev/null
            chmod +x /tmp/rustup-init
            /tmp/rustup-init -y --quiet --profile minimal --default-toolchain none
            export PATH="$HOME/.cargo/bin:$PATH"
            git config --global --add safe.directory "*"
            git clone --quiet /src /build
            make -C /build --no-print-directory release-archive
            for archive in /build/dist/exi-*-x86_64-unknown-linux-gnu.tar.gz; do
                cp "$archive" /out/
                chown "$HOST_UID:$HOST_GID" "/out/$(basename "$archive")"
            done
        ' || status=$?
    if [ -s "$cidfile" ]; then
        docker rm --force "$(cat "$cidfile")" > /dev/null
    fi
    [ "$status" -eq 0 ] || fail "the build container exited with $status"
    echo "wrote dist/exi-$version-x86_64-unknown-linux-gnu.tar.gz"
}

step_sdk() {
    local work="$WORK"
    clone_tag "$work/src"
    (cd "$work/src" && make --no-print-directory sdk && uv build --out-dir "$work/sdk" python)
    mkdir -p "$DIST"
    cp "$work/sdk"/* "$DIST/"
    echo "wrote the wheel and sdist of $version into dist/"
}

# The token named by a login keychain item, read when it is needed and passed
# only to the command that uses it.
keychain_token() {
    security find-generic-password -s "$1" -w 2> /dev/null || fail "the login keychain has no item $1"
}

# The token for a registry: the environment variable when the workflow or a
# caller provides one, else the login keychain item when it exists. Empty means
# the caller runs without a token; PyPI's trusted publishing exchanges the
# job's OIDC identity for one instead.
registry_token() {
    local name="$1" variable="$2"
    if [ -n "${!variable:-}" ]; then
        printf '%s' "${!variable}"
    elif security find-generic-password -s "$name" > /dev/null 2>&1; then
        security find-generic-password -s "$name" -w
    fi
}

step_publish() {
    require_clean
    git -C "$ROOT" fetch --quiet --tags origin main
    local head tagged remote_tag local_tag
    head="$(git -C "$ROOT" rev-parse HEAD)"
    tagged="$(git -C "$ROOT" rev-list -n 1 "$tag" 2> /dev/null)" || fail "$tag does not exist"
    [ "$head" = "$tagged" ] || fail "HEAD is $head; $tag names $tagged"
    local_tag="$(git -C "$ROOT" rev-parse "refs/tags/$tag")"
    remote_tag="$(git -C "$ROOT" ls-remote origin "refs/tags/$tag" | cut -f1)"
    [ "$remote_tag" = "$local_tag" ] || fail "origin's $tag is not the local tag"
    git -C "$ROOT" merge-base --is-ancestor HEAD origin/main || fail "HEAD is not on origin/main"

    local expected=""
    for target in $TARGETS; do
        expected="$expected exi-$version-$target.tar.gz"
    done
    expected="$expected exi_gateway-$version-py3-none-any.whl exi_gateway-$version.tar.gz"
    for asset in $expected; do
        [ -f "$DIST/$asset" ] || fail "dist/ lacks $asset"
    done
    cp "$ROOT/crates/exi-contract/generated/exi_v1_descriptor.bin" "$DIST/"
    expected="$expected exi_v1_descriptor.bin"
    # shellcheck disable=SC2086
    (cd "$DIST" && shasum -a 256 $expected > SHA256SUMS)
    expected="$expected SHA256SUMS"

    local notes="$WORK/notes" attached="$WORK/attached"
    mkdir -p "$attached"
    git -C "$ROOT" for-each-ref "refs/tags/$tag" --format='%(contents)' > "$notes"
    if ! gh release view "$tag" > /dev/null 2>&1; then
        # shellcheck disable=SC2086
        (cd "$DIST" && gh release create "$tag" --verify-tag --title "$tag" --notes-file "$notes" $expected)
    else
        # A draft left by an interrupted first attempt may hold no assets yet.
        gh release download "$tag" --dir "$attached" || [ -z "$(ls -A "$attached")" ]
        for asset in $expected; do
            if [ ! -e "$attached/$asset" ]; then
                gh release upload "$tag" "$DIST/$asset"
            elif ! cmp -s "$DIST/$asset" "$attached/$asset"; then
                fail "$asset is already attached to $tag with other bytes"
            fi
        done
        if [ "$(gh release view "$tag" --json isDraft --jq '.isDraft')" = "true" ]; then
            gh release edit "$tag" --draft=false
        fi
    fi

    # Both crates are published at every release, changed or not, so they
    # always share the version. One crates.io already has is skipped.
    local status token=""
    for crate in $PUBLISHED_CRATES; do
        status="$(curl -s -o /dev/null -w '%{http_code}' \
            -A 'exi-gateway release (https://github.com/selcuko/exi-gateway)' \
            "https://crates.io/api/v1/crates/$crate/$version")"
        case "$status" in
            200) echo "$crate $version is on crates.io" ;;
            404)
                [ -n "$token" ] || token="$(registry_token exi-crates-io-token CARGO_REGISTRY_TOKEN)"
                [ -n "$token" ] || fail "no crates.io token in the environment or the login keychain"
                (cd "$ROOT" && CARGO_REGISTRY_TOKEN="$token" cargo publish --locked -p "$crate")
                ;;
            *) fail "crates.io answered $status for $crate $version" ;;
        esac
    done
    # --check-url skips a file PyPI already has with the same bytes and refuses
    # one it has with other bytes. With no token uv exchanges the job's OIDC
    # identity for a short-lived one under trusted publishing.
    token="$(registry_token exi-pypi-token UV_PUBLISH_TOKEN)"
    if [ -n "$token" ]; then
        (cd "$DIST" && UV_PUBLISH_TOKEN="$token" uv publish \
            --check-url https://pypi.org/simple/ "exi_gateway-$version-py3-none-any.whl" "exi_gateway-$version.tar.gz")
    else
        (cd "$DIST" && uv publish \
            --check-url https://pypi.org/simple/ "exi_gateway-$version-py3-none-any.whl" "exi_gateway-$version.tar.gz")
    fi
}

case "${1:-}" in
    check) step_check ;;
    tag) step_tag ;;
    archive) step_archive ;;
    archive-linux) step_archive_linux ;;
    sdk) step_sdk ;;
    publish) step_publish ;;
    *) echo "usage: release.sh check|tag|archive|archive-linux|sdk|publish" >&2; exit 2 ;;
esac
