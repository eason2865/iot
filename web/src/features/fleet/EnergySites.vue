<script setup lang="ts">
import type { Model, Site } from "./types";

const props = defineProps<{ models: Model[]; sites: Site[]; more: boolean; busy: boolean }>();
const emit = defineEmits<{more: []; devices: [site: string]}>();
const modelLabel = (id: string) =>
  props.models.find((model) => model.id === id)?.label ?? id;
const columns = [
  { key: "activePowerKw", title: "有功 kW" },
  { key: "availableEnergyKwh", title: "可用 kWh" },
  { key: "availableUpKw", title: "可上调 kW" },
  { key: "availableDownKw", title: "可下调 kW" },
];
</script>

<template>
  <section class="grid">
    <div class="padded">
      <h2>站点指标</h2>
      <p class="muted">每个测点分别汇总最近 15 分钟的最新值。覆盖数为贡献该指标的设备数。</p>
    </div>
    <table v-if="sites.length">
      <thead>
        <tr>
          <th>站点</th>
          <th>产品</th>
          <th>设备数</th>
          <th v-for="column in columns" :key="column.key">{{ column.title }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="item in sites" :key="JSON.stringify([item.siteId, item.productId])">
          <td><button class="record-button" :disabled="busy" :title="'查看站点设备与预测配置'" @click="emit('devices',item.siteId)">{{ item.siteId }}</button></td>
          <td>{{ modelLabel(item.productId) }}</td>
          <td>{{ item.devices }}</td>
          <td v-for="column in columns" :key="column.key">
            <template v-if="item.metrics[column.key]">
              {{ item.metrics[column.key].value ?? '暂无新值' }}
              <small class="coverage muted">
                覆盖 {{ item.metrics[column.key].freshDevices }}/{{ item.devices }}
                <template v-if="item.metrics[column.key].staleDevices"> · 已过期 {{ item.metrics[column.key].staleDevices }}</template>
              </small>
            </template>
            <span v-else class="muted" aria-label="产品无此测点">—</span>
          </td>
        </tr>
      </tbody>
    </table>
    <p v-else class="empty">暂无站点设备</p>
    <button v-if="more" :disabled="busy" @click="emit('more')">加载更多站点</button>
  </section>
  <section v-for="model in models" :key="model.id">
    <h2>{{ model.label }} · v{{ model.version }}</h2>
    <table>
      <thead>
        <tr><th>测点</th><th>字段</th><th>单位</th><th>范围</th></tr>
      </thead>
      <tbody>
        <tr v-for="field in model.metrics" :key="field.key">
          <td>{{ field.label }}</td>
          <td><code>{{ field.key }}</code></td>
          <td>{{ field.unit }}</td>
          <td>{{ field.min }} ～ {{ field.max }}</td>
        </tr>
      </tbody>
    </table>
  </section>
</template>

<style scoped>
.coverage { display: block; white-space: nowrap; }
</style>
