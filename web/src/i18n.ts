import { messages } from "./locales/ota.ts";
import { english } from "./english.ts";

const key = "iot.console.language";
function language() {
  if (typeof window === "undefined") return "zh-CN";
  try { return window.localStorage.getItem(key) ?? navigator.language; }
  catch { return navigator.language; }
}
export const locale = language().toLowerCase().startsWith("zh") ? "zh-CN" : "en";

export function switchLanguage() {
  if (location.hash && !window.confirm(locale === "en"
    ? "Reload in Chinese? Unsaved edits will be lost."
    : "切换到英文并重新加载？未保存的编辑将丢失。")) return;
  try { window.localStorage.setItem(key, locale === "en" ? "zh-CN" : "en"); }
  catch {
    window.alert(locale === "en" ? "Cannot save language. Check browser storage permissions."
      : "无法保存语言设置，请检查浏览器存储权限。");
    return;
  }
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
