<script setup lang="ts">
import RecordButton from "../../RecordButton.vue";
import { commandStates, stamp, type CommandRecord } from "../../workspace";
defineProps<{ rows: CommandRecord[] }>();
const emit = defineEmits<{ open: [id: string] }>();
</script>
<template>
  <table>
    <thead>
      <tr>
        <th>命令 ID</th>
        <th>状态</th>
        <th>更新时间</th>
      </tr>
    </thead>
    <tbody>
      <tr v-for="c in rows" :key="c.id">
        <td>
          <RecordButton @click="emit('open', c.id)">{{ c.id }}</RecordButton>
        </td>
        <td>
          <span class="pill" :data-state="c.status">{{
            commandStates[c.status] || c.status
          }}</span>
        </td>
        <td>{{ stamp(c.updatedAt) }}</td>
      </tr>
    </tbody>
  </table>
</template>
