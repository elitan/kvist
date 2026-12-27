#!/usr/bin/env bash
# Fast static guardrails for GitHub workflows, core crate boundaries, and Vite dev-proxy CSRF config.
set -euo pipefail
cd "$(dirname "$0")/.."

fail() {
  printf 'guardrail failed: %s\n' "$1" >&2
  exit 1
}

# 1. Reject retired or unsupported GitHub Actions runners (including -large/-xlarge/-arm variants).
retired_re='(^|[^A-Za-z0-9._-])(macos-13|macos-14|ubuntu-20\.04)([^A-Za-z0-9._]|$)'
for wf in .github/workflows/*.yml .github/workflows/*.yaml; do
  [[ -e "$wf" ]] || continue
  matches="$(grep -nE "$retired_re" "$wf" | grep -vE '^[0-9]+:[[:space:]]*#' || true)"
  if [[ -n "$matches" ]]; then
    printf '%s:\n%s\n' "$wf" "$matches" >&2
    fail "$wf references a retired GitHub Actions runner (macos-13, macos-14, or ubuntu-20.04)"
  fi
done

# 2. Lint workflow YAML with actionlint when available (required in GitHub Actions).
if command -v actionlint >/dev/null 2>&1; then
  actionlint
elif [[ "${GITHUB_ACTIONS:-}" == true ]]; then
  fail "actionlint is required in GitHub Actions"
fi

# 3. Ensure web/vite.config.ts keeps changeOrigin: false on /rpc, /api, /auth, /_admin (#248).
vite_cfg="web/vite.config.ts"
[[ -f "$vite_cfg" ]] || fail "missing $vite_cfg"
if grep -Eq 'changeOrigin[[:space:]]*:[[:space:]]*true' "$vite_cfg"; then
  fail "$vite_cfg sets changeOrigin: true (breaks CSRF origin checks)"
fi
if ! grep -Eq 'changeOrigin[[:space:]]*:[[:space:]]*false' "$vite_cfg"; then
  fail "$vite_cfg must explicitly set changeOrigin: false on proxy rules"
fi
for route in /rpc /api /auth /_admin; do
  if ! grep -Fq "\"$route\"" "$vite_cfg" && ! grep -Fq "'$route'" "$vite_cfg"; then
    fail "$vite_cfg is missing proxy rule for $route"
  fi
done
if command -v bun >/dev/null 2>&1 && [[ -d web/node_modules ]]; then
  (cd web && bun test lib/vite-config.test.ts >/dev/null) \
    || fail "web/lib/vite-config.test.ts failed"
fi

# 4. Enforce AGENTS.md crate boundary: core crates must never depend on axum.
core_crates=(kvist-core kvist-store kvist-sql kvist-wire kvist-db kvist-proxy)
for crate in "${core_crates[@]}"; do
  manifest="crates/${crate}/Cargo.toml"
  [[ -f "$manifest" ]] || fail "missing $manifest"
  if grep -Eq '^[[:space:]]*axum([[:space:]]*=|\.)' "$manifest"; then
    fail "$manifest must not depend on axum"
  fi
done

tree_args=()
for crate in "${core_crates[@]}"; do
  tree_args+=(-p "$crate")
done
tree_out="$(cargo tree --locked -e normal,build "${tree_args[@]}")"
axum_deps="$(printf '%s\n' "$tree_out" | grep -E '(^| )axum(-core)? v' || true)"
if [[ -n "$axum_deps" ]]; then
  printf '%s\n' "$axum_deps" >&2
  fail "core crates must not depend on axum (directly or transitively)"
fi

# 5. Verify scripts/test-affected.sh dependency graph selection deterministically.
scripts/test-affected-check.sh

echo "guardrails: ok"
