<script setup lang="ts">
import { computed } from "vue";
import { Languages, Moon, Sun } from "@lucide/vue";
import { locale, switchLanguage, tr } from "./i18n";
import { theme, toggleTheme } from "./theme";

const languageLabel = locale === "en" ? "简体中文" : "English";
const themeLabel = computed(() => theme.value === "dark" ? tr("切换到浅色主题") : tr("切换到深色主题"));
</script>

<template>
  <div class="display-controls">
    <button type="button" :title="languageLabel" :aria-label="languageLabel" @click="switchLanguage">
      <Languages aria-hidden="true" />
    </button>
    <button type="button" :title="themeLabel" :aria-label="themeLabel" @click="toggleTheme">
      <Sun v-if="theme === 'dark'" aria-hidden="true" />
      <Moon v-else aria-hidden="true" />
    </button>
  </div>
</template>

<style scoped>
.display-controls {
  display: flex;
  gap: 4px;
  flex: none;
}
.display-controls button {
  display: grid;
  place-items: center;
  width: 40px;
  height: 40px;
  padding: 0;
  border: 0;
  background: transparent;
  color: var(--soft);
}
.display-controls button:hover {
  color: var(--accent);
  background: var(--accent-wash);
}
.display-controls svg {
  width: 21px;
  height: 21px;
  stroke-width: 1.85;
}
</style>
