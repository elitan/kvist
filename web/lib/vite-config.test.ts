import { expect, test } from "bun:test";
import config from "../vite.config";

test("dev proxy preserves Origin header (changeOrigin: false) on all routes", () => {
  const resolved =
    typeof config === "function"
      ? config({ command: "serve", mode: "development" })
      : config;
  expect(resolved && typeof resolved === "object" && "server" in resolved).toBe(
    true,
  );
  const proxy = (resolved as { server?: { proxy?: Record<string, unknown> } })
    .server?.proxy;
  expect(proxy).toBeDefined();

  const entries = Object.entries(proxy ?? {});
  expect(entries.length).toBeGreaterThan(0);

  // CSRF checks rely on the browser's original Origin/Host header on mutating routes (#248).
  for (const route of ["/rpc", "/api", "/auth", "/_admin"]) {
    expect(proxy?.[route], `missing proxy rule for ${route}`).toBeDefined();
  }
  for (const [route, rule] of entries) {
    expect(
      typeof rule,
      `proxy rule for ${route} must be an options object`,
    ).toBe("object");
    expect(
      (rule as { changeOrigin?: unknown })?.changeOrigin,
      `proxy rule for ${route} must set changeOrigin: false`,
    ).toBe(false);
  }
});
