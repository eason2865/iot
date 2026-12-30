<script setup lang="ts">
import { locale, tr } from "../../i18n.ts";
import { Activity, ArrowUpRight, RadioTower } from "@lucide/vue";
import { serviceNames, targetState, type Monitoring } from "../../workspace";
defineProps<{
  data?: Monitoring;
  error?: string;
  compact?: boolean;
  grafanaURL?: string;
}>();
defineEmits<{ open: [] }>();
</script>
<template>
  <section class="monitor-panel" :class="{ compact }">
    <div class="panel-heading">
      <div class="panel-title">
        <Activity />
        <h2>{{ tr('服务抓取状态') }}</h2>
      </div>
      <button
        v-if="compact"
        class="icon-button"
        :aria-label="tr('查看平台监控')"
        @click="$emit('open')"
      >
        <ArrowUpRight />
      </button>
      <a
        v-else-if="grafanaURL"
        class="button-link"
        :href="grafanaURL"
        target="_blank"
        rel="noopener noreferrer"
        >{{ tr('打开 Grafana') }} <ArrowUpRight
      /></a>
    </div>
    <div class="monitor-source">
      Prometheus
      <span v-if="data"
        >·
        {{
          new Date(data.at).toLocaleTimeString(locale, { hour12: false })
        }}
        {{ tr('采样') }}</span
      >
    </div>
    <p v-if="error" role="status">{{ error }}</p>
    <div v-else-if="data" class="target-list">
      <div v-for="s in data.services" :key="s.name" class="target-row">
        <span
          class="target-indicator"
          :class="!s.total ? 'unknown' : s.up === s.total ? 'good' : 'bad'"
        ></span>
        <div>
          <strong>{{ serviceNames[s.name] || s.name }}</strong
          ><small>{{ s.name }}</small>
        </div>
        <span class="target-ratio" :aria-label="targetState(s)"
          >{{ s.total ? s.up + " / " + s.total : "—"
          }}<small v-if="!compact">{{ targetState(s) }}</small></span
        >
      </div>
    </div>
    <p v-else role="status">{{ tr('正在读取…') }}</p>
    <div v-if="!compact" class="caption">
      <RadioTower /> {{ tr('数值为成功抓取目标数 / 已发现目标数。') }}
    </div>
  </section>
</template>
