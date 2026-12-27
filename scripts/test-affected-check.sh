#!/usr/bin/env bash
# Deterministic --dry-run checks for scripts/test-affected.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

fail() {
  printf 'test-affected-check failed: %s\n' "$1" >&2
  if [[ -n "${2:-}" ]]; then
    printf '%s\n' "$2" >&2
  fi
  exit 1
}

assert_line() {
  grep -qxF -- "$2" <<<"$1" || fail "$3 (missing exact line: $2)" "$1"
}

assert_has() {
  grep -qF -- "$2" <<<"$1" || fail "$3 (missing: $2)" "$1"
}

assert_not() {
  ! grep -qF -- "$2" <<<"$1" || fail "$3 (unexpected: $2)" "$1"
}

# 1. kvist-store change fans out to all transitive reverse dependents (excluding kvist-core and cli).
out="$(KVIST_CHANGED_FILES="crates/kvist-store/src/lib.rs" scripts/test-affected.sh --dry-run)"
assert_line "$out" "affected crates: kvist-db kvist-proxy kvist-sql kvist-store kvist-wire server" "kvist-store fanout"
assert_not "$out" "kvist-core" "kvist-store should not include kvist-core"
assert_not "$out" " cli" "kvist-store should not include cli"

# 2. kvist-proxy change maps only to kvist-proxy and server.
out="$(KVIST_CHANGED_FILES="crates/kvist-proxy/src/lib.rs" scripts/test-affected.sh --dry-run)"
assert_line "$out" "affected crates: kvist-proxy server" "kvist-proxy fanout"
for excluded in kvist-store kvist-sql kvist-wire kvist-db kvist-core cli; do
  assert_not "$out" "$excluded" "kvist-proxy should not include $excluded"
done

# 3. Root config files trigger guardrails note alongside any affected crates.
out="$(KVIST_CHANGED_FILES=$'.github/workflows/test.yml\nCargo.toml\ncrates/kvist-proxy/src/lib.rs' scripts/test-affected.sh --dry-run)"
assert_has "$out" "note: root files changed (.github/workflows/test.yml Cargo.toml)" "root file note"
assert_line "$out" "[dry-run] just guardrails" "root file runs guardrails"
assert_line "$out" "affected crates: kvist-proxy server" "root file still runs affected crates"

# 4. web/ and packages/ changes select their JS suites without Rust crates.
out="$(KVIST_CHANGED_FILES="web/lib/vite-config.test.ts" scripts/test-affected.sh --dry-run)"
assert_has "$out" "[dry-run] (cd web && bun run test)" "web change runs web tests"
assert_not "$out" "affected crates:" "web change skips Rust crates"

out="$(KVIST_CHANGED_FILES="packages/kvist-live/src/index.ts" scripts/test-affected.sh --dry-run)"
assert_has "$out" "cd packages && bun run typecheck && bun run test" "packages change runs SDK tests"
assert_not "$out" "affected crates:" "packages change skips Rust crates"

# 5. Unrelated doc-only change reports no affected targets.
out="$(KVIST_CHANGED_FILES="README.md" scripts/test-affected.sh --dry-run)"
assert_has "$out" "test-affected: no affected targets" "doc-only change"

# 6. Real git diff path executes cleanly with --dry-run.
scripts/test-affected.sh --dry-run HEAD >/dev/null

echo "test-affected-check: ok"
