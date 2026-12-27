import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

declare const process: { env: Record<string, string | undefined> };
const api = `http://localhost:${process.env.PORT ?? 3000}`;
const apiProxy = { target: api, changeOrigin: false };

export default defineConfig({
  resolve: {
    alias: [
      { find: "northstack", replacement: "/northstack/index.ts" },
      { find: /^@\/(.*)/, replacement: "/$1" },
    ],
  },
  plugins: [tailwindcss(), react()],
  server: {
    strictPort: true,
    port: 5173,
    proxy: {
      "/rpc": apiProxy,
      "/api": apiProxy,
      "/events": apiProxy,
      "/files": apiProxy,
      "/auth": apiProxy,
      "/_admin": apiProxy,
      "/healthz": apiProxy,
      "/readyz": apiProxy,
    },
  },
  build: { outDir: "dist", emptyOutDir: true },
});
