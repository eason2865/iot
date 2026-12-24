import { messages } from "./locales/ota.ts";
import { english } from "./english.ts";

const key = "iot.console.language";
export const locale = typeof window !== "undefined" &&
  !(localStorage.getItem(key) ?? navigator.language).toLowerCase().startsWith("zh")
  ? "en" : "zh-CN";

export function switchLanguage() {
  if (location.hash && !window.confirm(locale === "en"
    ? "Reload in Chinese? Unsaved edits will be lost."
    : "切换到英文并重新加载？未保存的编辑将丢失。")) return;
  localStorage.setItem(key, locale === "en" ? "zh-CN" : "en");
  location.reload();
}

export function tr(message: string) {
  if (locale !== "en") return message;
  const text = message.trim();
  return Object.hasOwn(english, text) ? message.replace(text, english[text]) : message;
}

export function message(key: keyof typeof messages, params: Parameters<(typeof messages)[typeof key]["en"]>[0]) {
  return messages[key][locale](params);
}
