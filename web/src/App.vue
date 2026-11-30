<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from "vue";

import AlertSessions, { type AlertRecord } from "./AlertSessions.vue";

type Grant = { write: boolean; diagnose: boolean };
type Session = {
  grafanaURL?: string;
  platformAlerts: boolean;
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
  trace: {
    state: string;
    stages?: { name: string; start: string; durationMs: number }[];
  };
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
const section = computed(() =>
  path.value[1] === "alerts"
    ? "alerts"
    : path.value[1] === "commands"
      ? "commands"
      : "devices",
);
const id = computed(() => path.value[2] || "");
const commandView = computed(() => section.value === "commands" && !!id.value);
const title = computed(() =>
  section.value === "alerts"
    ? "告警会话"
    : commandView.value
      ? "命令详情"
      : id.value
        ? "设备详情"
        : section.value === "commands"
          ? "命令记录"
          : "设备列表",
);
const sub = computed(() => "/tenants/" + encodeURIComponent(tenant.value));
const labels: Record<string, string> = {
  acked: "已回执",
  sent: "已下发",
  created: "已创建",
  published: "已发布",
  failed: "执行失败",
  timeout: "已超时",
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
      const p = await api<Page<Command>>(
        (id.value ? endpoint : base) + "/commands" + query,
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
    if (version === epoch) busy.value = false;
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
      <div class="mark">∿</div>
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
    <aside>
      <div class="brand"><b class="mark">∿</b> IoT Console</div>
      <label class="tenant"
        >当前租户<select
          :value="tenant"
          @change="go(($event.target as HTMLSelectElement).value, 'devices')"
        >
          <option v-for="(_, t) in session.tenants" :key="t">{{ t }}</option>
        </select></label
      >
      <nav>
        <button
          :class="{ active: section === 'devices' }"
          @click="go(tenant, 'devices')"
        >
          ▦　设备列表</button
        ><button
          :class="{ active: section === 'commands' }"
          @click="go(tenant, 'commands')"
        >
          ≡　命令记录
        </button>
        <button
          v-if="session.platformAlerts"
          :class="{ active: section === 'alerts' }"
          @click="go(tenant, 'alerts')"
        >
          告警会话
        </button>
        <a
          v-if="session.grafanaURL"
          :href="session.grafanaURL"
          target="_blank"
          rel="noopener noreferrer"
          >↗　Grafana 监控</a
        >
      </nav>
      <div class="account">
        <span>{{ session.user }}</span
        ><button @click="logout">退出</button>
      </div>
    </aside>
    <main>
      <header>
        <div class="crumb">
          {{ section === "alerts" ? "平台运维" : tenant }}　/　{{ title }}
        </div>
        <button @click="load()" :disabled="busy || sending || diagnosing">
          刷新
        </button>
      </header>
      <div class="heading">
        <h1>{{ title }}</h1>
        <button v-if="device && grant?.write" @click="editing = !editing">
          下发命令
        </button>
      </div>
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
        class="lookup"
        @submit.prevent="go(tenant, 'devices', lookup)"
      >
        <input
          v-model.trim="lookup"
          placeholder="输入完整设备 ID"
          aria-label="设备 ID"
          required
        /><button>打开设备</button>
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
            <button
              class="link"
              @click="go(tenant, 'devices', command.deviceId)"
            >
              {{ command.deviceId }}
            </button>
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
        <h3>
          链路阶段 ·
          {{ labels[diagnosis.trace.state] || diagnosis.trace.state }}
        </h3>
        <ol>
          <li v-for="(s, i) in diagnosis.trace.stages" :key="i">
            <code>{{ s.name }}</code
            >　{{ stamp(s.start) }}　{{ s.durationMs.toFixed(2) }} ms
          </li>
        </ol>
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
        v-if="section !== 'alerts' && !commandView && (!id || device)"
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
                <button class="link" @click="go(tenant, 'devices', d.deviceId)">
                  {{ d.deviceId }}
                </button>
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
                <button class="link" @click="go(tenant, 'commands', c.id)">
                  {{ c.id }}
                </button>
              </td>
              <td>
                <span class="pill">{{ labels[c.status] || c.status }}</span>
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
