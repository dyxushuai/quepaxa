#!/usr/bin/env bash
# Checks the TLAPS proofs: QuePaxa.tla is safe (QuePaxaSafety.tla, QuePaxaRecordStep.tla,
# QuePaxaInductive.tla), and so are Membership.tla's window rule and retirement
# (MembershipProof.tla, MembershipRecover.tla), Reads.tla's reads (ReadsLemmas.tla,
# ReadsProof.tla) and Content.tla's decided content durable at a majority (ContentProof.tla).
# Uses tlapm 1.6, fetched (pinned, checksum
# verified) into target/tlapm-<digest>. On Linux x86_64 it runs directly; elsewhere, in a
# linux/amd64 ubuntu:24.04 container (needs Docker). Arguments go to tlapm, e.g. --cleanfp
# to re-prove every obligation instead of reusing proved ones.
#
# tlapm 1.6 is only published as the rolling `1.6.0-pre` release (the only one that bundles
# its provers), which upstream replaces on every build. So the archive comes from an
# unmodified copy attached to a release of this repository. To move to a newer tlapm, run
# the proofs with it, attach it to a new `tools-tlapm-*` release and pin its digest here.
#
# Usage: verification/tla/prove.sh [tlapm args]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
version=1.6.0-pre
mirror=tools-tlapm-1.6.0-pre-20261107
sha256=9ce497d92f96907ea205badb44dee0436260b898a4c415de22eabd52cfc0ec07
url=https://github.com/dyxushuai/quepaxa/releases/download/$mirror/tlapm-$version-x86_64-linux-gnu.tar.gz
# The digest in the path: a new pin never reuses an install of another archive.
tools=$root/target/tlapm-${sha256:0:12}
work=$root/target/tlaps

digest() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi; }
if [[ ! -x $tools/bin/tlapm ]]; then
  mkdir -p "$root/target"
  curl -fsSL -o "$tools.tar.gz.part" "$url"
  [[ $(digest "$tools.tar.gz.part" | cut -d' ' -f1) == "$sha256" ]] || {
    echo "tlapm archive checksum mismatch ($url)"; rm -f "$tools.tar.gz.part"; exit 1; }
  rm -rf "$tools.unpack" && mkdir "$tools.unpack"
  tar xzf "$tools.tar.gz.part" -C "$tools.unpack"
  rm -rf "$tools" && mv "$tools.unpack/tlapm" "$tools"
  rm -rf "$tools.unpack" "$tools.tar.gz.part"
fi

mkdir -p "$work"
modules=(QuePaxaSafety.tla QuePaxaRecordStep.tla QuePaxaInductive.tla MembershipProof.tla
  MembershipRecover.tla ReadsLemmas.tla ReadsProof.tla ContentProof.tla)
# A module that states a theorem and is not listed here would never be checked.
for f in "$here"/*.tla; do
  if grep -Eq '^[[:space:]]*(THEOREM|LEMMA|PROPOSITION|COROLLARY)\b' "$f" && [[ " ${modules[*]} " != *" $(basename "$f") "* ]]; then
    echo "prove.sh: $(basename "$f") states a theorem but is not in modules"; exit 1
  fi
done
cp "$here"/QuePaxa.tla "$here"/QuePaxaProof.tla "$here"/Membership.tla "$here"/Reads.tla "$here"/Content.tla \
  "${modules[@]/#/$here/}" "$work/"
if [[ $(uname -sm) == "Linux x86_64" ]]; then
  cd "$work" && exec "$tools/bin/tlapm" "$@" "${modules[@]}"
fi
exec docker run --rm --platform linux/amd64 --user "$(id -u):$(id -g)" \
  -v "$tools:/tlapm:ro" -v "$work:/w" -w /w ubuntu:24.04 /tlapm/bin/tlapm "$@" "${modules[@]}"
