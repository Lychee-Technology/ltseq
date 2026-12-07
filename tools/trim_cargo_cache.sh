#!/usr/bin/env bash
# Trim a CI job's cargo cache to what the next run can reuse, before
# actions/cache saves it (#439, docs/CI_RUST_CACHE.md).
#
#     bash tools/trim_cargo_cache.sh [TARGET_DIR]
#
# TARGET_DIR defaults to $CARGO_TARGET_DIR, then `target`; the cargo home to
# $CARGO_HOME, then ~/.cargo. What is removed:
#
# - this crate's own artifacts (its test binaries, libraries, fingerprints
#   and build-script output) and any incremental state (ci.yml turns
#   incremental compilation off; the state is removed should a build make
#   it anyway). A fresh checkout gives every source file a new mtime, so
#   cargo rebuilds this crate in every run whatever the cache holds, and
#   these files are most of the bytes a saved entry would carry: each debug
#   test binary is over a gigabyte before compression.
# - `target/cargo-timings`, the --timings reports, which are uploaded as an
#   artifact and are no build input.
# - `registry/src`, the extracted crate sources: cargo extracts them again
#   from the `.crate` archives in `registry/cache`, which are kept.
#
# The dependencies' artifacts, fingerprints and build-script outputs stay:
# they are what makes a restored cache warm. Removing a file can only make
# cargo rebuild what the file held, so a trimmed cache can make a build
# slower, never wrong.
set -euo pipefail

target=${1:-${CARGO_TARGET_DIR:-target}}
cargo_home=${CARGO_HOME:-$HOME/.cargo}
crate=ltseq_core

rm -rf "$target/cargo-timings" "$cargo_home/registry/src"

for profile in "$target"/*/; do
    [ -d "$profile" ] || continue
    rm -rf "${profile}incremental" "${profile}examples"
    rm -rf "${profile}deps/"*"$crate"* "${profile}.fingerprint/$crate"-* "${profile}build/$crate"-*
    # The crate's library uplifted from deps/ (libltseq_core.so or .dylib),
    # dep-info files and cargo's lock file: the only plain files cargo
    # writes at the top of a profile directory.
    find "$profile" -maxdepth 1 -type f -delete
done
