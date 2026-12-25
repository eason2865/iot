import { defineConfig } from "vite";
import vue from "@vitejs/plugin-vue";

export default defineConfig({
  base: "/console/",
  plugins: [vue()],
  build: { outDir: "../internal/console/static/dist", emptyOutDir: true },
  server: { proxy: { "/console/api": process.env.VITE_API_TARGET || "http://127.0.0.1:18080" } },
});
