<script setup lang="ts">
import { ChevronRight } from "@lucide/vue";
</script>

<template>
  <button type="button" class="record-button">
    <span v-if="$slots.icon" class="record-icon" aria-hidden="true"
      ><slot name="icon"
    /></span>
    <span class="record-label"><slot /></span>
    <ChevronRight class="record-chevron" aria-hidden="true" />
  </button>
</template>
