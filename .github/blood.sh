#!/bin/bash
# Puts the compiler that clot is written for in the PATH of what comes after, on a machine of GitHub's.
set -euo pipefail
version=0.0.23
sum=22bc7b4896607dfc0d69dab91db54416b94367b81646e77d12054f682866ec9a
to="$RUNNER_TEMP/blood"
mkdir -p "$to"
curl -fsSL --retry 3 -o "$to.tar.gz" "https://github.com/anomalyco/blood/releases/download/v$version/blood-$version-linux-x86_64.tar.gz"
echo "$sum  $to.tar.gz" | sha256sum -c -
tar xzf "$to.tar.gz" -C "$to"
echo "$to" >> "$GITHUB_PATH"
"$to/blood" --version
