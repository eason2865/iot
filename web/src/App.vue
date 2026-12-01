<script setup lang="ts">
import EnergyWorkspace from "./features/energy/EnergyWorkspace.vue";
import TenantSwitcher from "./TenantSwitcher.vue";
import RecordButton from "./RecordButton.vue";
import { computed, onMounted, onUnmounted, ref, watch } from "vue";

import PeopleManager from "./PeopleManager.vue";
import AuditEvents from "./AuditEvents.vue";
import AlertSessions, { type AlertRecord } from "./AlertSessions.vue";

import {
  Activity,
  BellRing,
  Blocks,
  ArrowRight,
  Users,
  ClipboardList,
  Clock3,
  ChevronRight,
  Command as CommandIcon,
  Cpu,
  Layers3,
  LayoutDashboard,
  LogOut,
  Menu,
  Network,
  Plus,
  RefreshCw,
  Search,
  Terminal,
  X,
} from "@lucide/vue";
import OverviewPanel from "./OverviewPanel.vue";
import CommandTimeline from "./CommandTimeline.vue";
import ScenarioDiagrams from "./ScenarioDiagrams.vue";
import ServiceMonitor from "./ServiceMonitor.vue";
import RegisterDevice from "./RegisterDevice.vue";
import {
  commandStates,
  type CommandTrace,
  type Grant,
  type Overview,
  type Monitoring,
} from "./workspace";
type Session = {
  manageUsers: boolean;
  audit: boolean;
  grafanaURL?: string;
  platformAlerts: boolean;
  energy?: boolean;
  user: string;
  tenants: Record<string, Grant>;
};
type Device = { deviceId: string; productId: string; createdAt: string };
type Command = {
  id: string;
  deviceId: string;
  status: string;
  payload: unknown;
  result?: { errorCode?: string; payload: unknown };
  updatedAt: string;
};
type Sample = { msgId: string; type: string; ts: number; payload: unknown };
type Diagnosis = {
  finding: string;
  trace: CommandTrace;
  metrics: { state: string; allWorkerTargetsUp?: boolean };
  modelAdvice?: string;
  modelStatus: string;
};
type Page<T> = { items: T[]; nextCursor?: string };

const session = ref<Session>(),
  loginName = ref(""),
  loginKey = ref(""),
  error = ref(""),
  busy = ref(false);
const locationKey = ref(location.hash),
  lookup = ref(""),
  tab = ref<"telemetry" | "commands">("telemetry");
const alerts = ref<AlertRecord[]>([]);
const devices = ref<Device[]>([]),
  device = ref<Device>(),
  health = ref<{ online: boolean; lastSeenAt: string }>();
const telemetry = ref<Sample[]>([]),
  commands = ref<Command[]>([]),
  command = ref<Command>(),
  diagnosis = ref<Diagnosis>();
const next = ref(""),
  diagnosing = ref(false),
  sending = ref(false),
  editing = ref(false),
  payload = ref("{}");
let pending: { path: string; body: string; key: string } | undefined;
let epoch = 0;
const accessViewVersion = ref(0);
const energyRefresh = ref(0);
const path = computed(() => {
  try {
    return locationKey.value
      .slice(1)
      .split("/")
      .filter(Boolean)
      .map(decodeURIComponent);
  } catch {
    return [];
  }
});
const tenant = computed(
  () => path.value[0] || Object.keys(session.value?.tenants || {})[0] || "",
);
const grant = computed(() => session.value?.tenants[tenant.value]);
const nav = [
  {
    key: "overview",
    label: "工作台总览",
    icon: LayoutDashboard,
    group: "工作空间",
  },
  { key: "devices", label: "设备管理", icon: Cpu, group: "工作空间" },
  { key: "energy", label: "能源工作台", icon: Activity, group: "工作空间", energy: true },
  { key: "commands", label: "命令中心", icon: Terminal, group: "工作空间" },
  {
    key: "monitoring",
    label: "平台监控",
    icon: Activity,
    group: "平台运维",
    platform: true,
  },
  {
    key: "alerts",
    label: "AI 告警助手",
    icon: BellRing,
    group: "平台运维",
    platform: true,
  },
  {
    key: "audit",
    label: "操作审计",
    icon: ClipboardList,
    group: "访问管理",
    permission: "audit",
  },
  {
    key: "people",
    label: "人员与角色",
    icon: Users,
    group: "访问管理",
    permission: "manageUsers",
  },
  { key: "tenants", label: "租户与权限", icon: Layers3, group: "访问管理" },
];
const visibleNav = computed(() =>
  nav.filter(
    (n) =>
      (!n.platform || session.value?.platformAlerts) &&
      (!n.energy || session.value?.energy) &&
      (!n.permission ||
        (n.permission === "audit"
          ? session.value?.audit
          : session.value?.manageUsers)),
  ),
);
const section = computed(
  () => nav.find((n) => n.key === path.value[1])?.key || "overview",
);
const id = computed(() => path.value[2] || "");
const commandView = computed(() => section.value === "commands" && !!id.value);
const title = computed(() =>
  commandView.value
    ? "命令详情"
    : section.value === "devices" && id.value
      ? "设备详情"
      : nav.find((n) => n.key === section.value)!.label,
);
const summary = ref<Overview>(),
  monitor = ref<Monitoring>(),
  monitorError = ref(""),
  commandsError = ref("");
const filterStatus = ref(""),
  filterDevice = ref(""),
  appliedDevice = ref(""),
  menuOpen = ref(false),
  registering = ref(false);
const refreshed = ref<Date>();
const platformView = computed(() =>
  ["alerts", "monitoring"].includes(section.value),
);
const sub = computed(() => "/tenants/" + encodeURIComponent(tenant.value));
const labels: Record<string, string> = {
  ...commandStates,
  partial: "追踪证据不完整",
  ok: "已获取",
  no_data: "暂无采样",
  unavailable: "暂不可用",
  disabled: "未启用",
};
function stamp(value?: string | number) {
  return value && !String(value).startsWith("0001-")
    ? new Date(value).toLocaleString("zh-CN", { hour12: false })
    : "—";
}
function go(t: string, s: string, item = "") {
  location.hash =
    "/" + [t, s, ...(item ? [item] : [])].map(encodeURIComponent).join("/");
}
function hashChange() {
  locationKey.value = location.hash;
}
function msg(e: unknown) {
  return e instanceof Error ? e.message : "请求失败";
}
async function api<T>(
  path: string,
  method = "GET",
  body?: unknown,
  key?: string,
): Promise<T> {
  const res = await fetch("/console/api" + path, {
    method,
    headers: {
      "Content-Type": "application/json",
      "X-Console-Request": "1",
      ...(key ? { "Idempotency-Key": key } : {}),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!res.ok) {
    if (res.status === 401 && path != "/session") session.value = undefined;
    const text = await res.text();
    let message = text;
    try {
      message = JSON.parse(text).error || text;
    } catch {
      /* plain text error */
    }
    throw Error(message.trim() || String(res.status));
  }
  return res.status === 204 ? (undefined as T) : res.json();
}
async function authenticate() {
  busy.value = true;
  error.value = "";
  try {
    await api("/session", "POST", {
      user: loginName.value,
      key: loginKey.value,
    });
    loginKey.value = "";
    session.value = await api<Session>("/session");
    if (
      !session.value.tenants[tenant.value] ||
      !visibleNav.value.some((n) => n.key === section.value)
    )
      go(Object.keys(session.value.tenants)[0], "overview");
  } catch (e) {
    error.value = msg(e);
  } finally {
    busy.value = false;
  }
}
async function logout() {
  try {
    await api("/session", "DELETE");
    session.value = undefined;
    location.hash = "";
    error.value = "";
  } catch (e) {
    error.value = msg(e);
  }
}
onMounted(async () => {
  window.addEventListener("hashchange", hashChange);
  try {
    session.value = await api<Session>("/session");
  } catch (e) {
    if (msg(e) !== "请登录") error.value = msg(e);
  }
});
onUnmounted(() => window.removeEventListener("hashchange", hashChange));
watch([locationKey, session], () => {
  menuOpen.value = false;
  registering.value = false;
  filterStatus.value = "";
  appliedDevice.value = "";
  filterDevice.value = "";
  tab.value = "telemetry";
  lookup.value = "";
  pending = undefined;
  editing.value = false;
  payload.value = "{}";
  void load();
});
async function load(more = false) {
  const version = ++epoch;
  error.value = "";
  busy.value = true;
  diagnosing.value = false;
  sending.value = false;
  if (!more) {
    next.value = "";
    alerts.value = [];
    summary.value = undefined;
    monitor.value = undefined;
    monitorError.value = "";
    commandsError.value = "";
    devices.value = [];
    telemetry.value = [];
    commands.value = [];
    command.value = undefined;
    device.value = undefined;
    health.value = undefined;
    diagnosis.value = undefined;
  }
  try {
    if (!session.value) return;
    if (!grant.value) throw Error("当前账号无权访问此租户");
    if (section.value === "audit" || section.value === "people") {
      if (!visibleNav.value.some((n) => n.key === section.value))
        throw Error("当前账号缺少访问权限");
      accessViewVersion.value++;
      return;
    }
    if (section.value === "tenants" || section.value === "energy") return;
    if (section.value === "monitoring") {
      if (!session.value.platformAlerts) throw Error("需要平台运维权限");
      const result = await api<Monitoring>("/monitoring");
      if (version === epoch) monitor.value = result;
      return;
    }
    if (section.value === "overview") {
      const [overview, recent, targets] = await Promise.allSettled([
        api<Overview>(sub.value + "/overview"),
        api<Page<Command>>(sub.value + "/commands?pageSize=5"),
        session.value.platformAlerts
          ? api<Monitoring>("/monitoring")
          : Promise.resolve(undefined),
      ]);
      if (version !== epoch) return;
      if (overview.status === "rejected") throw overview.reason;
      summary.value = overview.value;
      if (recent.status === "fulfilled") commands.value = recent.value.items;
      else commandsError.value = msg(recent.reason);
      if (targets.status === "fulfilled") monitor.value = targets.value;
      else monitorError.value = msg(targets.reason);
      return;
    }
    if (section.value === "alerts") {
      if (!session.value.platformAlerts) throw Error("需要平台告警权限");
      const result = await api<Page<AlertRecord>>("/alerts");
      if (version === epoch) alerts.value = result.items;
      return;
    }
    const base = sub.value,
      endpoint = base + "/devices/" + encodeURIComponent(id.value);
    const query =
      "?pageSize=25" +
      (more ? "&cursor=" + encodeURIComponent(next.value) : "");
    if (commandView.value) {
      const result = await api<Command>(
        base + "/commands/" + encodeURIComponent(id.value),
      );
      if (version === epoch) command.value = result;
      return;
    }
    if (id.value && !more) {
      const [d, h] = await Promise.all([
        api<Device>(endpoint),
        api<{ online: boolean; lastSeenAt: string }>(endpoint + "/status"),
      ]);
      if (version !== epoch) return;
      device.value = d;
      health.value = h;
    }
    if (id.value && tab.value === "telemetry") {
      const p = await api<Page<Sample>>(endpoint + "/telemetry" + query);
      if (version !== epoch) return;
      telemetry.value.push(...p.items);
      next.value = p.nextCursor || "";
    } else if (section.value === "commands" || id.value) {
      const filters = new URLSearchParams();
      if (filterStatus.value) filters.set("status", filterStatus.value);
      if (!id.value && appliedDevice.value)
        filters.set("deviceId", appliedDevice.value);
      const p = await api<Page<Command>>(
        (id.value ? endpoint : base) +
          "/commands" +
          query +
          (filters.size ? "&" + filters.toString() : ""),
      );
      if (version !== epoch) return;
      commands.value.push(...p.items);
      next.value = p.nextCursor || "";
    } else {
      const p = await api<Page<Device>>(base + "/devices" + query);
      if (version !== epoch) return;
      devices.value.push(...p.items);
      next.value = p.nextCursor || "";
    }
  } catch (e) {
    if (version === epoch) error.value = msg(e);
  } finally {
    if (version === epoch) {
      busy.value = false;
      if (!error.value) refreshed.value = new Date();
    }
  }
}
async function registerDevice(input: {
  deviceId: string;
  productId: string;
  secret: string;
}) {
  const version = epoch;
  const created = await api<Device>(sub.value + "/devices", "POST", input);
  if (version === epoch) {
    registering.value = false;
    go(tenant.value, "devices", created.deviceId);
  }
}
function switchTab(value: "commands" | "telemetry") {
  tab.value = value;
  void load();
}
async function diagnose() {
  const version = epoch;
  diagnosing.value = true;
  error.value = "";
  try {
    const d = await api<Diagnosis>(
      sub.value + "/commands/" + encodeURIComponent(id.value) + "/diagnoses",
      "POST",
      {},
    );
    if (version === epoch) diagnosis.value = d;
  } catch (e) {
    if (version === epoch) error.value = msg(e);
  } finally {
    if (version === epoch) diagnosing.value = false;
  }
}
async function send() {
  const version = epoch;
  sending.value = true;
  error.value = "";
  try {
    const data = JSON.parse(payload.value);
    if (!data || Array.isArray(data) || typeof data !== "object")
      throw Error("请输入 JSON 对象");
    const target =
        sub.value + "/devices/" + encodeURIComponent(id.value) + "/commands",
      body = JSON.stringify(data);
    if (!pending || pending.path !== target || pending.body !== body)
      pending = { path: target, body, key: crypto.randomUUID() };
    const c = await api<Command>(
      target,
      "POST",
      { payload: data },
      pending.key,
    );
    if (version === epoch) {
      pending = undefined;
      go(tenant.value, "commands", c.id);
    }
  } catch (e) {
    if (version === epoch) error.value = msg(e);
  } finally {
    if (version === epoch) sending.value = false;
  }
}
</script>

<template>
  <div v-if="!session" class="login">
    <form class="loginCard" @submit.prevent="authenticate">
      <div class="mark"><Network /></div>
      <h1>设备运维控制台</h1>
      <label
        >人员账号<input
          v-model.trim="loginName"
          required
          autocomplete="username"
          autofocus /></label
      ><label
        >个人访问密钥<input
          v-model="loginKey"
          required
          type="password"
          autocomplete="current-password"
      /></label>
      <p v-if="error" role="alert">{{ error }}</p>
      <button class="primary" :disabled="busy">登录</button>
    </form>
  </div>
  <div v-else class="shell">
    <aside :class="{ expanded: menuOpen }">
      <div class="brand">
        <span class="mark"><Network /></span><span>IoT Console</span
        ><button
          class="mobile-menu"
          aria-label="导航菜单"
          :aria-expanded="menuOpen"
          @click="menuOpen = !menuOpen"
        >
          <component :is="menuOpen ? X : Menu" />
        </button>
      </div>
      <div class="aside-body">
        <TenantSwitcher
          :current="tenant"
          :tenants="Object.keys(session.tenants)"
          @select="go($event, 'overview')"
        />
        <nav aria-label="主导航">
          <template
            v-for="group in ['工作空间', '平台运维', '访问管理']"
            :key="group"
          >
            <div
              class="nav-group"
              v-if="visibleNav.some((n) => n.group === group)"
            >
              <small>{{ group }}</small>
              <button
                v-for="n in visibleNav.filter((n) => n.group === group)"
                :key="n.key"
                :class="{ active: section === n.key }"
                :aria-current="section === n.key ? 'page' : undefined"
                @click="
                  menuOpen = false;
                  go(tenant, n.key);
                "
              >
                <component :is="n.icon" />{{ n.label }}
              </button>
            </div> </template
          ><a
            v-if="session.grafanaURL && !session.platformAlerts"
            :href="session.grafanaURL"
            target="_blank"
            rel="noopener noreferrer"
            >Grafana 监控 ↗</a
          >
        </nav>
        <div class="account">
          <span class="avatar">{{
            session.user.slice(0, 1).toUpperCase()
          }}</span
          ><span>{{ session.user }}</span
          ><button aria-label="退出" title="退出" @click="logout">
            <LogOut />
          </button>
        </div>
      </div>
    </aside>
    <main>
      <header>
        <div class="crumb">
          <Blocks />
          <span>{{
            platformView
              ? "平台运维"
              : ["tenants", "people", "audit"].includes(section)
                ? "访问管理"
                : tenant
          }}</span
          ><ChevronRight /><b>{{ title }}</b>
        </div>
        <button
          class="refresh"
          @click="section === 'energy' ? energyRefresh++ : load()"
          :disabled="busy || sending || diagnosing || registering"
        >
          <RefreshCw />刷新
        </button>
      </header>
      <div
        class="heading"
        :class="{ 'overview-header': section === 'overview' }"
      >
        <div>
          <h1>{{ title }}</h1>
          <p v-if="section === 'overview'" class="subtitle">
            {{ tenant }} <span> / </span>
            {{
              refreshed
                ? refreshed.toLocaleDateString("zh-CN", {
                    year: "numeric",
                    month: "long",
                    day: "numeric",
                  })
                : "当前租户"
            }}
          </p>
        </div>
        <span v-if="section === 'overview' && refreshed" class="window-time"
          ><Clock3 />更新于
          {{ refreshed.toLocaleTimeString("zh-CN", { hour12: false }) }}</span
        >
        <button
          v-if="section === 'devices' && !id && grant?.registerDevices"
          class="primary"
          @click="registering = true"
        >
          <Plus />注册设备
        </button>
        <button
          v-if="device && grant?.write"
          class="primary"
          @click="editing = !editing"
        >
          <CommandIcon />下发命令
        </button>
      </div>
      <RegisterDevice
        v-if="registering"
        :save="registerDevice"
        @close="registering = false"
      />
      <EnergyWorkspace v-if="section === 'energy' && session.energy && grant" :key="tenant" :tenant="tenant" :grant="grant" :api="api" :refresh-key="energyRefresh" />
      <OverviewPanel
        v-if="section === 'overview' && summary"
        :summary="summary"
        :commands="commands"
        :commands-error="commandsError"
        :platform="session.platformAlerts"
        :monitor="monitor"
        :monitor-error="monitorError"
        @navigate="(s, id) => go(tenant, s, id)"
      />
      <ServiceMonitor
        v-if="section === 'monitoring' && monitor"
        :data="monitor"
        :grafanaURL="session.grafanaURL"
      />
      <ScenarioDiagrams v-if="section === 'monitoring' && session.platformAlerts && grant" />
      <PeopleManager
        v-if="section === 'people' && session.manageUsers && grant"
        :key="accessViewVersion"
        :api="api"
        :user="session.user"
      />
      <AuditEvents
        v-if="section === 'audit' && session.audit && grant"
        :key="accessViewVersion"
        :api="api"
      />
      <section v-if="section === 'tenants' && grant" class="grid">
        <div class="panel-heading padded">
          <div class="panel-title">
            <Layers3 />
            <h2>已授权租户</h2>
          </div>
          <span class="muted"
            >{{ Object.keys(session.tenants).length }} 个租户</span
          >
        </div>
        <table>
          <thead>
            <tr>
              <th>租户</th>
              <th>账号权限</th>
              <th>工作空间</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(g, t) in session.tenants" :key="t">
              <td>{{ t }}</td>
              <td>
                <div class="grant-list">
                  <span>查看</span><span v-if="g.write">命令下发</span
                  ><span v-if="g.registerDevices">设备注册</span
                  ><span v-if="g.diagnose">命令诊断</span>
                </div>
              </td>
              <td>
                <button class="row-action" @click="go(t, 'overview')">
                  进入工作台 <ArrowRight aria-hidden="true" />
                </button>
              </td>
            </tr>
          </tbody>
        </table>
      </section>
      <form
        v-if="section === 'commands' && !id"
        class="lookup filterbar"
        @submit.prevent="
          appliedDevice = filterDevice;
          load();
        "
      >
        <label
          >命令状态<select
            aria-label="命令状态"
            v-model="filterStatus"
            @change="
              appliedDevice = filterDevice;
              load();
            "
          >
            <option value="">全部状态</option>
            <option
              v-for="(label, key) in commandStates"
              :key="key"
              :value="key"
            >
              {{ label }}
            </option>
          </select></label
        ><label
          >设备 ID<input
            v-model.trim="filterDevice"
            placeholder="完整设备 ID" /></label
        ><button><Search />查询</button>
      </form>
      <p v-if="error" class="error" role="alert">{{ error }}</p>
      <AlertSessions
        v-if="section === 'alerts' && session.platformAlerts && !busy && !error"
        :alerts="alerts"
        :answer="
          (id, messages) =>
            api('/alerts/' + encodeURIComponent(id) + '/messages', 'POST', {
              messages,
            })
        "
      />
      <form
        v-if="section === 'devices' && !id"
        class="lookup filterbar"
        @submit.prevent="go(tenant, 'devices', lookup)"
      >
        <input
          v-model.trim="lookup"
          placeholder="输入完整设备 ID"
          aria-label="设备 ID"
          required
        /><button><Search />打开设备</button>
      </form>
      <section v-if="device">
        <div class="deviceHead">
          <h2>{{ device.deviceId }}</h2>
          <span class="pill">{{ health?.online ? "在线" : "离线" }}</span>
        </div>
        <dl>
          <dt>产品 ID</dt>
          <dd>{{ device.productId }}</dd>
          <dt>最近上报</dt>
          <dd>{{ stamp(health?.lastSeenAt) }}</dd>
        </dl>
        <form v-if="editing" class="compose" @submit.prevent="send">
          <label
            >发给 {{ device.deviceId }} 的命令载荷<textarea
              v-model="payload"
              rows="4"
              required
            ></textarea></label
          ><button class="primary" :disabled="sending || busy">确认下发</button>
        </form>
        <div class="tabs">
          <button
            :aria-pressed="tab === 'telemetry'"
            @click="switchTab('telemetry')"
            :disabled="sending"
          >
            遥测记录</button
          ><button
            :aria-pressed="tab === 'commands'"
            @click="switchTab('commands')"
            :disabled="sending"
          >
            设备命令
          </button>
        </div>
      </section>
      <section v-if="command">
        <div class="deviceHead">
          <h2>{{ command.id }}</h2>
          <span class="pill">{{
            labels[command.status] || command.status
          }}</span>
        </div>
        <dl>
          <dt>设备</dt>
          <dd>
            <RecordButton @click="go(tenant, 'devices', command.deviceId)">
              {{ command.deviceId }}
            </RecordButton>
          </dd>
          <dt>更新时间</dt>
          <dd>{{ stamp(command.updatedAt) }}</dd>
        </dl>
        <h3>下发载荷</h3>
        <pre>{{ JSON.stringify(command.payload, null, 2) }}</pre>
        <h3>执行结果</h3>
        <pre>{{
          command.result
            ? JSON.stringify(command.result, null, 2)
            : "暂无设备回执"
        }}</pre>
        <button
          v-if="grant?.diagnose"
          class="primary"
          @click="diagnose"
          :disabled="diagnosing"
        >
          {{ diagnosing ? "正在取证…" : "诊断命令" }}
        </button>
      </section>
      <section v-if="diagnosis">
        <h2>命令诊断</h2>
        <p>{{ diagnosis.finding }}</p>
        <CommandTimeline :trace="diagnosis.trace" />
        <p>
          Worker 指标 ·
          {{
            diagnosis.metrics.allWorkerTargetsUp === undefined
              ? labels[diagnosis.metrics.state]
              : diagnosis.metrics.allWorkerTargetsUp
                ? "抓取正常"
                : "部分抓取失败"
          }}
        </p>
        <h3>模型建议</h3>
        <p>{{ diagnosis.modelAdvice || labels[diagnosis.modelStatus] }}</p>
      </section>
      <section
        v-if="
          ['devices', 'commands'].includes(section) &&
          !commandView &&
          (!id || device)
        "
        class="grid"
      >
        <table v-if="section === 'devices' && !id">
          <thead>
            <tr>
              <th>设备 ID</th>
              <th>产品 ID</th>
              <th>注册时间</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="d in devices" :key="d.deviceId">
              <td>
                <RecordButton @click="go(tenant, 'devices', d.deviceId)">
                  {{ d.deviceId }}
                </RecordButton>
              </td>
              <td>{{ d.productId }}</td>
              <td>{{ stamp(d.createdAt) }}</td>
            </tr>
          </tbody>
        </table>
        <table v-else-if="id && tab === 'telemetry'">
          <thead>
            <tr>
              <th>上报时间</th>
              <th>类型</th>
              <th>载荷</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="s in telemetry" :key="s.msgId">
              <td>{{ stamp(s.ts) }}</td>
              <td>{{ s.type }}</td>
              <td>
                <code>{{ JSON.stringify(s.payload) }}</code>
              </td>
            </tr>
          </tbody>
        </table>
        <table v-else>
          <thead>
            <tr>
              <th>命令 ID</th>
              <th>状态</th>
              <th>更新时间</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="c in commands" :key="c.id">
              <td>
                <RecordButton @click="go(tenant, 'commands', c.id)">
                  {{ c.id }}
                </RecordButton>
              </td>
              <td>
                <span class="pill" :data-state="c.status">{{
                  labels[c.status] || c.status
                }}</span>
              </td>
              <td>{{ stamp(c.updatedAt) }}</td>
            </tr>
          </tbody>
        </table>
        <div
          v-if="
            !busy &&
            !error &&
            !devices.length &&
            !telemetry.length &&
            !commands.length
          "
          class="empty"
        >
          暂无记录
        </div>
        <button v-if="next" :disabled="busy" @click="load(true)">
          加载更多
        </button>
      </section>
      <p v-if="busy" role="status">正在读取…</p>
    </main>
  </div>
</template>
