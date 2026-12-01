#!/usr/bin/env bash
# Runs after a failed Linux wheel build. maturin-action installs maturin inside
# the manylinux container with an unauthenticated, unretried
# `curl -L <release url> | tar -xz`. When github.com rejects that download,
# the build log only shows "gzip: stdin: not in gzip format".
#
# Repeat the same anonymous download from this runner. If it is rejected,
# emit an error annotation that names the cause. retry_runner_loss.js matches
# the annotation text and reruns the job, so keep the two in sync.
set -uo pipefail

url="https://github.com/PyO3/maturin/releases/latest/download/maturin-x86_64-unknown-linux-musl.tar.gz"
body="${RUNNER_TEMP:-/tmp}/maturin-download-check"

status=$(curl -sSL --max-time 120 -o "$body" -w '%{http_code}' "$url") || true
if [[ "$status" == "200" ]] && gzip -t "$body" 2>/dev/null; then
    echo "An anonymous maturin download from this runner works, so the wheel build failed for another reason. See the Build wheels log."
    rm -f "$body"
    exit 0
fi

echo "Anonymous download of $url returned HTTP ${status:-none}. Response start:"
head -c 1000 "$body" 2>/dev/null || true
echo
echo "::error title=maturin download rejected::Anonymous maturin download from github.com failed on this runner (HTTP ${status:-none}). This is not caused by the code under test; rerun the job."
rm -f "$body"
