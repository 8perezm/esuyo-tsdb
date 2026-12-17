#!/bin/bash
# cc/c++ wrapper for ASan fuzz builds on the server: rustc links the
# sanitizer runtime as  -Wl,--whole-archive <librustc-nightly_rt.asan.a>
# -Wl,--no-whole-archive  which zig cc rejects ("unsupported linker
# arg"). Pull the archive out of the whole-archive group and pass it
# as a trailing positional archive instead (its symbols are referenced
# by instrumented objects, so the linker still pulls what it needs).
args=()
extra=()
for a in "$@"; do
  case "$a" in
    -Wl,*librustc-nightly_rt.asan.a) extra+=("${a#-Wl,}") ;;
    *librustc-nightly_rt.asan.a) extra+=("$a") ;;
    --target=x86_64-unknown-linux-gnu) args+=("--target=x86_64-linux-gnu") ;;
    *) args+=("$a") ;;
  esac
done
tool="$(basename "$0")"
exec "$HOME/.local/bin/$tool" "${args[@]}" "${extra[@]}"
