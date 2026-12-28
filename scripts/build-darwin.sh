#!/usr/bin/env bash
# Cross-link the FFI library on Linux. Zig supplies Darwin's text stubs;
# Rust's Mach-O linker handles the cdylib export list that Zig cc rejects.
set -euo pipefail
target=${1:?expected an Apple Darwin target}
case "$target" in
  aarch64-apple-darwin|x86_64-apple-darwin) ;;
  *) exit 2 ;;
esac

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
stub=$(dirname "$(realpath "$(command -v zig)")")/lib/libc/darwin/libSystem.tbd
test -s "$stub"
for lib in System c m; do
  ln -s "$stub" "$tmp/lib$lib.tbd"
done
# rustc recognizes a linker called ld as a direct linker, not a C driver.
RUST_LLD="$(rustc --print target-libdir)/../bin/rust-lld"
export RUST_LLD
cat > "$tmp/ld" <<'LINK'
#!/bin/sh
exec "$RUST_LLD" -flavor darwin "$@"
LINK
chmod +x "$tmp/ld"
export RUSTFLAGS="-C linker=$tmp/ld -C link-arg=-Z -L native=$tmp -C link-arg=-install_name -C link-arg=@rpath/libquepaxa_ffi.dylib"
cargo build --locked --release -p quepaxa-ffi --target "$target"

out=${CARGO_TARGET_DIR:-target}/$target/release/libquepaxa_ffi
for lib in "$out.a" "$out.dylib"; do
  llvm-readobj --file-headers "$lib" | awk '/^Arch:/ {print $2}' | sort -u > "$tmp/arch"
  diff -u <(echo "${target%%-*}") "$tmp/arch"
done
llvm-objdump --macho --dylib-id "$out.dylib" | grep -Fx '@rpath/libquepaxa_ffi.dylib'
grep -oE 'qpx_[a-zA-Z0-9_]+\(' crates/quepaxa-ffi/include/quepaxa.h | tr -d '(' | sort -u > "$tmp/api"
llvm-nm -gUj "$out.dylib" | sed 's/^_//' | sort > "$tmp/exports"
diff -u "$tmp/api" "$tmp/exports"
