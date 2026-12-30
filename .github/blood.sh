#!/bin/bash
# Puts the compiler that clot is written for in the PATH of what comes after, on a machine of GitHub's.
set -euo pipefail
version=0.0.27
sum=cf8ed8424b7a6bf28425c3464ba9f4d4c005bd0a3c424a14df612ece0e28878a
to="$RUNNER_TEMP/blood"
mkdir -p "$to"
curl -fsSL --retry 3 -o "$to.tar.gz" "https://github.com/anomalyco/blood/releases/download/v$version/blood-$version-linux-x86_64.tar.gz"
echo "$sum  $to.tar.gz" | sha256sum -c -
tar xzf "$to.tar.gz" -C "$to"
echo "$to" >> "$GITHUB_PATH"
"$to/blood" --version
