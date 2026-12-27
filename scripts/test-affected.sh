#!/usr/bin/env bash
# Runs tests only for workspace crates and JS packages affected by changes since <base>.
# Usage: scripts/test-affected.sh [--dry-run] [base]
set -euo pipefail
cd "$(dirname "$0")/.."

dry_run=0
base=""
for arg in "$@"; do
  case "$arg" in
    --dry-run|-n) dry_run=1 ;;
    -h|--help) echo "usage: $0 [--dry-run] [base]"; exit 0 ;;
    -*) echo "unknown option: $arg" >&2; exit 2 ;;
    *) [[ -z "$base" ]] || { echo "unexpected argument: $arg" >&2; exit 2; }; base="$arg" ;;
  esac
done

collect_changed() {
  local ref="${1:-}"
  {
    if [[ -n "$ref" ]]; then
      if git merge-base "$ref" HEAD >/dev/null 2>&1; then
        git -c core.quotePath=false diff --name-only --no-renames "$ref...HEAD" --
      else
        git -c core.quotePath=false diff --name-only --no-renames "$ref" HEAD --
      fi
    fi
    git -c core.quotePath=false diff --name-only --no-renames
    git -c core.quotePath=false diff --name-only --no-renames --cached
    git -c core.quotePath=false ls-files --others --exclude-standard
  } | sed '/^$/d' | sort -u
}

if [[ -n "${KVIST_CHANGED_FILES+x}" ]]; then
  changed="$(printf '%s\n' "$KVIST_CHANGED_FILES" | sed '/^$/d' | sort -u)"
elif [[ -n "$base" ]]; then
  git rev-parse --verify --quiet "$base^{commit}" >/dev/null || { echo "unknown base: $base" >&2; exit 2; }
  changed="$(collect_changed "$base")"
else
  if git rev-parse --verify --quiet origin/main >/dev/null; then
    base="origin/main"
  elif git rev-parse --verify --quiet HEAD~1 >/dev/null; then
    base="HEAD~1"
  fi
  changed="$(collect_changed "$base")"
  if [[ -z "$changed" && "$base" == "origin/main" ]] && git rev-parse --verify --quiet HEAD~1 >/dev/null; then
    base="HEAD~1"
    changed="$(collect_changed "$base")"
  fi
fi

if [[ -z "$changed" ]]; then
  echo "test-affected: no changed files"
  exit 0
fi

plan="$(python3 - "$changed" <<'PY'
import json, os, shlex, subprocess, sys

files = []
for raw in sys.argv[1].splitlines():
    f = raw.strip()
    while f.startswith("./"):
        f = f[2:]
    if f:
        files.append(f)

meta = json.loads(subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1"], text=True))
root = os.path.realpath(meta["workspace_root"])

pkg_dirs, rev = {}, {}
for pkg in meta["packages"]:
    rel = os.path.relpath(os.path.dirname(os.path.realpath(pkg["manifest_path"])), root).replace(os.sep, "/")
    pkg_dirs[pkg["name"]] = "" if rel == "." else rel
    rev.setdefault(pkg["name"], set())

for pkg in meta["packages"]:
    for dep in pkg["dependencies"]:
        if dep.get("path") and dep["name"] in pkg_dirs:
            rev[dep["name"]].add(pkg["name"])

by_len = sorted(pkg_dirs.items(), key=lambda kv: len(kv[1]), reverse=True)
affected, root_hits = set(), []
run_web = run_packages = False
root_files = {"Cargo.toml", "Cargo.lock", "clippy.toml", "justfile"}

for f in files:
    if f in root_files or f.startswith(".github/"):
        root_hits.append(f)
    if f == "web" or f.startswith("web/"):
        run_web = True
    if f == "packages" or f.startswith("packages/"):
        run_packages = True
    for name, d in by_len:
        if d and (f == d or f.startswith(d + "/")):
            affected.add(name)
            break

queue = list(affected)
while queue:
    cur = queue.pop()
    for parent in rev.get(cur, ()):
        if parent not in affected:
            affected.add(parent)
            queue.append(parent)

print("crates=(" + " ".join(shlex.quote(c) for c in sorted(affected)) + ")")
print("root_hits=(" + " ".join(shlex.quote(r) for r in root_hits) + ")")
print(f"run_web={int(run_web)}")
print(f"run_packages={int(run_packages)}")
PY
)"
eval "$plan"

if (( ${#root_hits[@]} == 0 && ${#crates[@]} == 0 && run_web == 0 && run_packages == 0 )); then
  echo "test-affected: no affected targets"
  exit 0
fi

if (( ${#root_hits[@]} > 0 )); then
  echo "note: root files changed (${root_hits[*]}); running just guardrails (run 'just verify' for a full workspace check)"
  if (( dry_run )); then echo "[dry-run] just guardrails"; else just guardrails; fi
fi

if (( ${#crates[@]} > 0 )); then
  echo "affected crates: ${crates[*]}"
  pkg_args=()
  for c in "${crates[@]}"; do pkg_args+=(-p "$c"); done
  if command -v cargo-nextest >/dev/null 2>&1; then
    cmd=(cargo nextest run "${pkg_args[@]}")
  else
    cmd=(cargo test "${pkg_args[@]}")
  fi
  if (( dry_run )); then echo "[dry-run] ${cmd[*]}"; else "${cmd[@]}"; fi
fi

if (( run_web )); then
  echo "affected web: web/"
  if (( dry_run )); then echo "[dry-run] (cd web && bun run test)"; else (cd web && bun run test); fi
fi

if (( run_packages )); then
  echo "affected packages: packages/"
  if (( dry_run )); then
    echo "[dry-run] cargo build -p kvist-db --bin kvistdb && (cd packages && bun run typecheck && bun run test)"
  else
    cargo build -p kvist-db --bin kvistdb
    (cd packages && bun run typecheck && bun run test)
  fi
fi
