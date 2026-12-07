#!/bin/sh
# Regenerates crates/cowshed-core/wire-fixtures.json, the napi wire corpus cowshed-core serializes (cowshed:wire-fixtures).
#
# cowshed:lint reads the corpus while this runs. Written in place (the render, then tidy formatting
# over it), a reader saw a truncated file or the unformatted render. Both steps write into a staging
# directory under tmp/ (git-ignored, so Nx and tidy never see it) on the same file system as crates/,
# and one rename(2) publishes the finished file: a reader sees the old corpus or the new one.
set -eu
corpus=crates/cowshed-core/wire-fixtures.json
mkdir -p tmp
staging=$(mktemp -d tmp/wire-fixtures.XXXXXX)
trap 'rm -rf "$staging"' EXIT
COWSHED_WIRE_FIXTURES="$PWD/$staging/rendered.json" cargo --frozen test -p cowshed-napi --quiet the_committed_wire_corpus_is_what_core_serializes
"${SMOO_TIDY:-tidy}" up --stdin="$corpus" <"$staging/rendered.json" >"$staging/wire-fixtures.json"
mv -f "$staging/wire-fixtures.json" "$corpus"
