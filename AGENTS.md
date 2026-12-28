# Agent Notes — Kvist v3 (Rust + northstack)

- Run `just guide` for the conventions of the web framework, northstack. It prints the guide of the version pinned in `Cargo.toml`.
- Always run `just check` after schema, Rust, or React changes; use `just test-affected` for fast scoped tests and run `just verify` before finishing.
- Never edit generated files by hand: `server/src/db/schema.rs`, `server/sqlx.toml`, `web/northstack/`, `.sqlx/`.
- Use `northstack::db::begin(&pool)` (never `pool.begin()`) for SQLite write transactions (`BEGIN IMMEDIATE`).
- Keep storage, SQL execution, wire protocol, and proxy logic inside `crates/kvist-{core,store,sql,wire,db,proxy}` (no Axum there).
- Keep `server/src/features/*` thin: validate inputs, coordinate `KvistDbManager` + `BranchRouteTable` + SQLite, and emit `ctx.realtime()` SSE invalidations.
- For UI in `web/`, use `import { api, navigate, useRealtime } from "northstack"` and shadcn/ui primitives under `web/components/ui/`. Keep stable shells/metadata separate from volatile query content with focused `<Suspense>` boundaries.
- Markdown: do not repeat what code, `--help` or OpenAPI already says. `doc_quickstart.rs` and `doc_rest.rs` run the commands, SQL and requests in `README.md` and `docs/`; update the page when they fail.
- Commit and PR titles use `type(scope): short description`.
- Use `gh` for GitHub work. Be concise and use simple words.
- Read `docs/decisions.md` before proposing or researching architecture changes so settled choices and "Won't Do" items are not re-litigated.
