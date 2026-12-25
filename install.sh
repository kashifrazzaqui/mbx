#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INSTALL_DIR="${MBX_INSTALL_DIR:-$HOME/.local/bin}"
SKILL_DIR="${MBX_SKILL_DIR:-$HOME/.agents/skills/mbx}"

echo "Building mbx and agent-mbx (release)..."
cargo build --release --manifest-path "$REPO_ROOT/Cargo.toml" -p mbx

TARGET_DIR="$(cargo metadata --manifest-path "$REPO_ROOT/Cargo.toml" --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"

mkdir -p "$INSTALL_DIR"
install -m 0755 "$TARGET_DIR/release/mbx" "$INSTALL_DIR/mbx"
install -m 0755 "$TARGET_DIR/release/agent-mbx" "$INSTALL_DIR/agent-mbx"

mkdir -p "$SKILL_DIR"
install -m 0644 "$REPO_ROOT/skills/mbx/SKILL.md" "$SKILL_DIR/SKILL.md"

echo ""
echo "Installed:"
echo "  $INSTALL_DIR/mbx"
echo "  $INSTALL_DIR/agent-mbx"
echo "  $SKILL_DIR/SKILL.md"
echo ""
echo "Next steps:"
echo "  1. Ensure $INSTALL_DIR is on your PATH"
echo "  2. Run: mbx doctor --setup-harnesses"
echo "  3. Optional OS auto-start: mbx daemon install"
