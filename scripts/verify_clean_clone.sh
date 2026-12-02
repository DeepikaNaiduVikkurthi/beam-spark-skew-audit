#!/usr/bin/env bash
set -euo pipefail
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT
git clone --quiet "$REPO_DIR" "$TMP_DIR/repo"
cd "$TMP_DIR/repo"
make verify
echo "Clean clone verification passed."
