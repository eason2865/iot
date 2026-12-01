<script setup lang="ts">
import type { Model, Site } from "./types";

const props = defineProps<{ models: Model[]; sites: Site[] }>();
const modelLabel = (id: string) =>
  props.models.find((model) => model.id === id)?.label ?? id;
</script>

<template>
  <section class="grid">
    <div class="padded">
      <h2>站点指标</h2>
      <p class="muted">按站点和产品汇总近 15 分钟内各设备的最新样本。</p>
    </div>
    <table v-if="sites.length">
      <thead>
        <tr>
          <th>站点</th>
          <th>产品</th>
          <th>有样本 / 设备</th>
          <th>有功 kW</th>
          <th>可用 kWh</th>
          <th>可上调 kW</th>
          <th>可下调 kW</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="item in sites" :key="JSON.stringify([item.siteId, item.productId])">
          <td>{{ item.siteId }}</td>
          <td>{{ modelLabel(item.productId) }}</td>
          <td>{{ item.freshSamples }} / {{ item.devices }}</td>
          <td>{{ item.activePowerKw ?? '—' }}</td>
          <td>{{ item.availableEnergyKwh ?? '—' }}</td>
          <td>{{ item.availableUpKw ?? '—' }}</td>
          <td>{{ item.availableDownKw ?? '—' }}</td>
        </tr>
      </tbody>
    </table>
    <p v-else class="empty">暂无站点设备</p>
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
