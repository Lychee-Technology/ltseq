#!/usr/bin/env bash
# Install the Rust toolchain rust-toolchain.toml pins, and check that cargo in
# this checkout runs it (#473).
#
# CI runs this from the repository root in place of an action that installs
# whatever stable is current. `rustup toolchain install` without a name
# installs the toolchain the file names, with its components (rustup 1.28 or
# later). The check fails the job when the compiler cargo would run is not the
# pinned channel, as a RUSTUP_TOOLCHAIN variable or a `rustup override` would
# make it, since every cache key and lint result assumes the pin.
set -euo pipefail

file=rust-toolchain.toml
channel="$(sed -n 's/^channel = "\([^"]*\)"$/\1/p' "$file")"
if [ -z "$channel" ] || [ "$(printf '%s\n' "$channel" | wc -l)" -ne 1 ]; then
    echo "$file must hold exactly one line of the form: channel = \"X.Y.Z\"" >&2
    exit 1
fi

rustup toolchain install

version="$(rustc --version)"
case "$version" in
    "rustc $channel "*) ;;
    *)
        echo "$file pins $channel, but cargo here runs: $version" >&2
        rustup show active-toolchain >&2 || true
        exit 1
        ;;
esac

rustup show active-toolchain
rustc -vV
cargo -V
