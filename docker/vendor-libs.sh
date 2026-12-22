#!/usr/bin/env bash
#
# vendor-libs.sh - the cor-libs concord builds on, staged into the Docker build context
#
# Each library is exported from its local clone with `git archive` - the committed tree, no .git, no build output,
# no uncommitted work - into docker/vendor/<lib>.tar; MANIFEST.txt records the commit of each, and flags a clone
# with uncommitted changes (they are NOT in the image). The image builds what the person running `docker build`
# has, not whatever `main` is at that moment.
#
#   docker/vendor-libs.sh                     REF=HEAD: what each clone has committed on its current branch
#   REF=origin/main docker/vendor-libs.sh     each library's main as last fetched
#   docker build -f docker/Dockerfile -t concord:local .
#
# BASE: where the clones are (default ~/git).
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
set -euo pipefail

BASE="${BASE:-$HOME/git}"
REF="${REF:-HEAD}"
OUT="$(cd "$(dirname "$0")" && pwd)/vendor"
LIBS=(corBase corLog corAlloc corArgs corTree corJson corHttp corRest)

rm -rf "$OUT"
mkdir -p "$OUT"
manifest="$OUT/MANIFEST.txt"
echo "# the cor-libs in this image: library, commit, ref, state of the clone" > "$manifest"

for lib in "${LIBS[@]}"; do
  dir="$BASE/$lib"
  [ -d "$dir/.git" ] || { echo "vendor-libs: no clone at $dir" >&2; exit 1; }
  sha=$(git -C "$dir" rev-parse --short "$REF")
  state=clean
  [ -z "$(git -C "$dir" status --porcelain --untracked-files=no)" ] || state="UNCOMMITTED CHANGES NOT INCLUDED"
  git -C "$dir" archive --format=tar --prefix="$lib/" "$REF" > "$OUT/$lib.tar"
  printf '%-10s %s %s %s\n' "$lib" "$sha" "$REF" "$state" | tee -a "$manifest"
done
