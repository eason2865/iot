import { defineConfig } from "@playwright/test";

const baseURL = "http://127.0.0.1:4179/console/";
const preview = "pnpm exec vite preview --host 127.0.0.1 --port 4179 --strictPort";
export default defineConfig({
  forbidOnly: true,
  testDir: "./test/browser",
  use: { baseURL, locale: "zh-CN", timezoneId: "Asia/Shanghai", channel: process.env.PLAYWRIGHT_CHANNEL || undefined },
  webServer: {
    // Direct Playwright invocations do not run the managed build stage.
    command: process.env.IOT_TEST_WEB_BUILT === "1" ? preview : "pnpm run build && " + preview,
    reuseExistingServer: false,
    url: baseURL,
  },
});
