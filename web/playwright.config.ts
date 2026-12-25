import { defineConfig } from "@playwright/test";

const baseURL = "http://127.0.0.1:4179/console/";
export default defineConfig({
  forbidOnly: true,
  testDir: "./test/browser",
  use: { baseURL, locale: "zh-CN", timezoneId: "Asia/Shanghai", channel: process.env.PLAYWRIGHT_CHANNEL || undefined },
  webServer: {
    command: "pnpm exec vite preview --host 127.0.0.1 --port 4179 --strictPort",
    url: baseURL,
  },
});
