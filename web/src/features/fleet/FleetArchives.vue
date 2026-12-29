<script setup lang="ts">
import RecordTable from "../../RecordTable.vue";
import { tr, locale } from "../../i18n.ts";
import { stamp } from "../../workspace";
import type { ArchiveEntry } from "./types";

defineProps<{ archives: ArchiveEntry[]; nextArchive: string; busy: boolean; failure: string }>();
const emit = defineEmits<{ more: [] }>();
</script>
<template>
  <section>
    <h2>{{ tr('已核验的遥测归档') }}</h2>
    <p v-if="!archives.length && !busy && !failure">{{ tr('当前租户暂无归档记录') }}</p>
    <div v-if="archives.length" style="overflow-x: auto">
      <RecordTable>
        <thead><tr><th>{{ tr('收件时间范围') }}</th><th>{{ tr('样本数') }}</th><th>{{ tr('压缩大小') }}</th><th>{{ tr('核验时间') }}</th><th>{{ tr('对象路径') }}</th></tr></thead>
        <tbody>
          <tr v-for="row in archives" :key="row.key">
            <td>{{ stamp(row.firstAt) }} – {{ stamp(row.lastAt) }}</td>
            <td>{{ Number(row.samples).toLocaleString(locale) }}</td>
            <td>{{ (Number(row.bytes) / 1024).toFixed(1) }} KiB</td>
            <td>{{ stamp(row.verifiedAt) }}</td>
            <td><code style="overflow-wrap: anywhere">{{ row.key }}</code></td>
          </tr>
        </tbody>
      </RecordTable>
    </div>
    <button v-if="nextArchive" :disabled="busy" @click="emit('more')">{{ tr('加载更多') }}</button>
  </section>
</template>
