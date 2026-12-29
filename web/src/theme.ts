import { computed, ref, watchEffect } from "vue";

const key = "iot.console.theme";
const system = window.matchMedia("(prefers-color-scheme: dark)");
const systemDark = ref(system.matches);
system.addEventListener("change", event => { systemDark.value = event.matches; });

type Theme = "light" | "dark";
const preference = ref<Theme>();
try {
  const saved = localStorage.getItem(key);
  if (saved === "light" || saved === "dark") preference.value = saved;
} catch {
  // Storage may be disabled. Keep the preference in memory for this visit.
}

export const theme = computed(() => preference.value ?? (systemDark.value ? "dark" : "light"));

watchEffect(() => {
  const root = document.documentElement;
  root.dataset.theme = theme.value;
  document.querySelector('meta[name="theme-color"]')?.setAttribute(
    "content", getComputedStyle(root).getPropertyValue("--canvas").trim(),
  );
});

export function toggleTheme() {
  preference.value = theme.value === "light" ? "dark" : "light";
  try {
    localStorage.setItem(key, preference.value);
  } catch {
    // The theme still applies while moving between the login page and console.
  }
}
