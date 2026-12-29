<script setup lang="ts">
import RecordTable from "../../RecordTable.vue";
import { tr } from "../../i18n.ts";
import RecordButton from "../../RecordButton.vue";
import { commandLabel, stamp, type CommandRecord } from "../../workspace";
defineProps<{ rows: CommandRecord[] }>();
const emit = defineEmits<{ open: [id: string] }>();
</script>
<template>
  <RecordTable>
    <thead>
      <tr>
        <th>{{ tr('命令 ID') }}</th>
        <th>{{ tr('状态') }}</th>
        <th>{{ tr('更新时间') }}</th>
      </tr>
    </thead>
    <tbody>
      <tr v-for="c in rows" :key="c.id">
        <td>
          <RecordButton @click="emit('open', c.id)">{{ c.id }}</RecordButton>
        </td>
        <td>
          <span class="pill" :data-state="c.status">{{
            commandLabel(c)
          }}</span>
        </td>
        <td>{{ stamp(c.updatedAt) }}</td>
      </tr>
    </tbody>
  </RecordTable>
</template>
