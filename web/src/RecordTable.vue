<script setup lang="ts">
import { onMounted, onUpdated, ref, watch } from "vue";
import { useCompactScreen } from "./compactScreen";

const compact = useCompactScreen();
const table = ref<HTMLTableElement>();

// Reuse translated column headings, including permission-dependent columns.
function labelCells() {
  const el = table.value;
  if (!compact.value || !el?.tHead) return;
  const labels = Array.from(el.tHead.rows[0].cells, cell => cell.textContent?.trim() ?? "");
  for (const body of Array.from(el.tBodies)) {
    for (const row of Array.from(body.rows)) {
      for (const cell of Array.from(row.cells)) {
        const label = labels[cell.cellIndex];
        if (cell.dataset.label !== label) cell.dataset.label = label;
      }
    }
  }
}
onMounted(labelCells);
onUpdated(labelCells);
watch(compact, labelCells);
</script>

<template>
  <table ref="table" class="record-table"><slot /></table>
</template>

<style>
@media (max-width: 960px) {
  .record-table, .record-table tbody { display: block; }
  .record-table thead {
    position: absolute;
    width: 1px;
    height: 1px;
    overflow: hidden;
    clip-path: inset(50%);
  }
  .record-table tbody tr {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 10px 14px;
    padding: 14px;
    border-bottom: 1px solid var(--border);
  }
  .record-table tbody tr:last-child { border-bottom: 0; }
  .record-table td {
    padding: 0;
    border: 0;
    line-height: 1.45;
  }
  .record-table td::before {
    display: block;
    content: attr(data-label) / "";
    color: var(--muted);
    font-size: 12px;
    margin-bottom: 3px;
  }
  .record-table td:first-child,
  .record-table td:last-child:nth-child(even),
  .record-table td:has(.grant-list, pre) {
    grid-column: 1 / -1;
  }
  .record-table .record-button { color: var(--accent); }
}
@media (min-width: 681px) and (max-width: 960px) {
  .record-table tbody {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .record-table tbody tr { align-content: start; }
  .record-table tbody tr:nth-child(odd) { border-right: 1px solid var(--border); }
}
</style>
