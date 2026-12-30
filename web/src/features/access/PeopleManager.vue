<script setup lang="ts">
import RecordTable from "../../RecordTable.vue";
import { usePageRequest } from "../../composables/usePageRequest";
import { refreshAfterCommit, submitWrite } from "../../composables/workspaceActions";
import { tr } from "../../i18n.ts";
import { ref, onMounted, nextTick } from "vue";
import { Plus, Pencil } from "@lucide/vue";
import RoleManager from "./RoleManager.vue";
import TenantGrantEditor from "./TenantGrantEditor.vue";
import type { TenantRole } from "../../permissions";
import { roles, type Access, type Person } from "../../access";
import type { Request } from "../../request";
const props = defineProps<{ api: Request; user: string; ownRoles: string[] }>();
type Directory = {
  items: Person[];
  nextCursor: string;
  tenants: string[];
  roles?: TenantRole[];
  diagnosable: Record<string, boolean>;
  alertsAvailable: boolean;
};
const people = ref<Person[]>([]),
  catalog = ref<Directory>(),
  cursor = ref("");
const editingRoles = ref<TenantRole[]>([]);
const removedTenants = ref<string[]>([]);
const modal = ref<HTMLDialogElement>(),
  editing = ref(false),
  original = ref<Person>(),
  saving = ref(false),
  formError = ref(""),
  name = ref(""),
  email = ref(""),
  key = ref(""),
  showKey = ref(false),
  access = ref<Access>({ tenants: {} });
const { busy, error, run } = usePageRequest();
function load(more = false, committed = false) {
  return run(async (current, signal) => {
    const read = async () => {
      const page = await props.api<Directory>(
        "/accounts" + (more ? "?cursor=" + encodeURIComponent(cursor.value) : ""), { signal },
      );
      if (!current()) return;
      catalog.value = page;
      people.value = more ? [...people.value, ...page.items] : page.items;
      cursor.value = page.nextCursor;
    };
    if (committed) await refreshAfterCommit(read);
    else await read();
  });
}
onMounted(() => load());
function pending(p: Person) {
  return p.oidcOnly && !p.disabled && !Object.keys(p.tenants).length;
}
async function open(p?: Person) {
  editingRoles.value = catalog.value?.roles ?? [];
  original.value = p;
  name.value = p?.username || "";
  email.value = p?.email || "";
  key.value = "";
  showKey.value = false;
  formError.value = "";
  access.value = p
    ? {
        disabled: !!p.disabled,
        manageUsers: !!p.manageUsers,
        audit: !!p.audit,
        platformAlerts: !!p.platformAlerts,
        tenants: JSON.parse(JSON.stringify(p.tenants || {})),
      }
    : { tenants: {} };
  const available = new Set(catalog.value?.tenants);
  removedTenants.value = Object.keys(access.value.tenants).filter(tenant => !available.has(tenant));
  for (const tenant of removedTenants.value) delete access.value.tenants[tenant];
  for (const grant of Object.values(access.value.tenants)) {
    if (grant.permissions || grant.roles) {
      grant.roles ??= [];
      grant.permissions ??= [];
    }
  }
  editing.value = true;
  await nextTick();
  modal.value?.showModal();
}
function toggleTenant(t: string, enabled: boolean) {
  if (enabled) access.value.tenants[t] = { write: false, diagnose: false };
  else delete access.value.tenants[t];
}
function newKey() {
  key.value = Array.from(crypto.getRandomValues(new Uint8Array(32)), (v) =>
    v.toString(16).padStart(2, "0"),
  ).join("");
  showKey.value = true;
}
function close() {
  editing.value = false;
  key.value = "";
  showKey.value = false;
}
async function save() {
  if (saving.value) return;
  if (!access.value.disabled && !Object.keys(access.value.tenants).length) {
    formError.value = tr('请选择至少一个租户');
    return;
  }
  const roleRevisions: Record<string, number> = Object.create(null);
  for (const grant of Object.values(access.value.tenants)) {
    if (grant.permissions && !grant.permissions.length && !grant.roles?.length) {
      formError.value = tr("请选择角色或至少一项权限");
      return;
    }
    for (const role of editingRoles.value) {
      if (grant.roles?.includes(role.name)) roleRevisions[role.name] = role.revision;
    }
  }
  formError.value = "";
  saving.value = true;
  const person = original.value;
  try {
    await submitWrite(() => props.api(
      person ? "/accounts/" + encodeURIComponent(person.username) : "/accounts",
      person ? "PUT" : "POST",
      {
        username: name.value,
        revision: person?.revision ?? 0,
        email: person?.oidcOnly ? undefined : email.value,
        access: access.value,
        roleRevisions,
        key: key.value,
      },
    ));
    modal.value?.close();
    await load(false, true);
  } catch (e) {
    formError.value = (e as Error).message;
  } finally {
    saving.value = false;
  }
}
</script>
<template>
  <RoleManager v-if="catalog" :own-roles="ownRoles" :roles="catalog.roles ?? []" :api="api" :busy="busy" @saved="load(false,true)" />
  <section class="grid">
    <div class="panel-heading padded">
      <h2>{{ tr('人员目录') }}</h2>
      <button class="primary" :disabled="!catalog || busy" @click="open()">
        <Plus />{{ tr('开通人员') }}
      </button>
    </div>
    <p v-if="error" class="error" role="alert">{{ error }}</p>
    <RecordTable>
      <thead>
        <tr>
          <th>{{ tr('账号') }}</th>
          <th>{{ tr('平台角色') }}</th>
          <th>{{ tr('授权租户') }}</th>
          <th>{{ tr('状态') }}</th>
          <th>{{ tr('操作') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="p in people" :key="p.username">
          <td>
            <div class="identity-detail">
              <strong>{{ p.email }}</strong>
              <div v-if="p.displayName" class="muted">{{ p.displayName }}</div>
              <div class="muted">{{ tr('人员账号') }} · {{ p.username }}<span v-if="p.oidcOnly"> · OIDC</span></div>
            </div>
          </td>
          <td>{{ pending(p) ? "—" : roles(p) }}</td>
          <td>
            <div v-for="(grant, tenant) in p.tenants" :key="tenant">
              {{ tenant }} <small v-if="grant.roles?.length" class="muted">· {{ grant.roles.join(" / ") }}</small>
            </div>
            <span v-if="!Object.keys(p.tenants || {}).length">—</span>
          </td>
          <td>{{ p.disabled ? tr('已停用') : pending(p) ? tr('待授权') : tr('已启用') }}</td>
          <td>
            <span v-if="p.username === user">{{ tr('当前账号') }}</span
            ><button v-else class="row-action" @click="open(p)">
              <Pencil aria-hidden="true" />{{ tr('编辑授权') }}
            </button>
          </td>
        </tr>
      </tbody>
    </RecordTable>
    <p v-if="busy" class="empty">{{ tr('正在读取人员…') }}</p>
    <button v-if="cursor" :disabled="busy" @click="load(true)">{{ tr('加载更多') }}</button>
  </section>
  <dialog
    v-if="editing && catalog"
    ref="modal"
    class="access-dialog"
    aria-labelledby="person-name"
    @cancel="saving && $event.preventDefault()"
    @close="close"
  >
    <form @submit.prevent="save">
      <fieldset class="person-editor" :disabled="saving">
        <h2 id="person-name">{{ original ? tr('编辑授权') : tr('开通人员') }}</h2>
        <label class="field"
          >{{ tr('人员账号') }}<input
            v-model.trim="name"
            :readonly="!!original"
            required
            maxlength="128"
            autofocus
        /></label>
        <label class="field">
          {{ tr('邮箱') }}
          <input v-model.trim="email" type="email" required maxlength="254" autocomplete="off"
            :readonly="original?.oidcOnly" aria-describedby="person-email-hint" />
        </label>
        <small id="person-email-hint" class="muted">
          {{ original?.oidcOnly ? tr('统一登录账号不能更换邮箱') : tr('无需邮件验证。启用统一登录后，组织确认的邮箱持有人可使用此账号。') }}
        </small>
        <p v-if="original?.oidcOnly" class="muted">{{ tr('统一登录账号不支持个人访问密钥') }}</p>
        <label v-else class="field"
          >{{ original ? tr('更换个人访问密钥（可选）') : tr('个人访问密钥')
          }}<input
            v-model="key"
            :type="showKey ? 'text' : 'password'"
            :required="!original"
            minlength="32"
            maxlength="256"
            autocomplete="new-password"
        /></label>
        <div v-if="!original?.oidcOnly" class="key-actions">
          <button type="button" @click="newKey">{{ tr('生成随机密钥') }}</button
          ><button type="button" @click="showKey = !showKey">
            {{ showKey ? tr('隐藏密钥') : tr('显示密钥') }}
          </button>
        </div>
        <small v-if="key">{{ tr('保存前请复制密钥，交给账号本人。') }}</small>
        <fieldset>
          <legend>{{ tr('租户授权') }}</legend>
          <p v-if="removedTenants.length" role="status" class="muted">
            {{ tr('以下租户已移除，保存时将清除对应授权。') }}
            <strong>{{ removedTenants.join(' / ') }}</strong>
          </p>
          <div v-for="t in catalog.tenants" :key="t" class="tenant-grant">
            <label
              ><input
                type="checkbox"
                :checked="!!access.tenants[t]"
                @change="
                  toggleTenant(t, ($event.target as HTMLInputElement).checked)
                "
              />{{ t }}</label
            >
            <TenantGrantEditor v-if="access.tenants[t]" v-model="access.tenants[t]"
              :roles="editingRoles" :diagnosable="!!catalog.diagnosable[t]" :alerts-available="!!catalog.alertsAvailable" />
          </div>
        </fieldset>
        <fieldset>
          <legend>{{ tr('平台角色 · 跨租户') }}</legend>
          <div class="checks">
            <label
              ><input
                type="checkbox"
                v-model="access.manageUsers"
              />{{ tr('人员管理员') }}</label
            ><label><input type="checkbox" v-model="access.audit" />{{ tr('审计员') }}</label
            ><label
              ><input
                type="checkbox"
                :disabled="!catalog.alertsAvailable && !access.platformAlerts"
                v-model="access.platformAlerts"
              />{{ tr('平台值班员') }}</label
            >
          </div>
        </fieldset>
        <label v-if="original"
          ><input type="checkbox" v-model="access.disabled" />{{ tr('停用账号') }}</label
        >
        <p v-if="original" class="muted">{{ tr('保存变更后，该人员需要重新登录。') }}</p>
      </fieldset>
      <p v-if="formError" role="alert">{{ formError }}</p>
      <div class="form-actions">
        <button type="button" :disabled="saving" @click="modal?.close()">
          {{ tr('取消') }}</button
        ><button class="primary" :disabled="saving">
          {{ saving ? tr('正在保存…') : tr('保存') }}
        </button>
      </div>
    </form>
  </dialog>
</template>

<style scoped>
.identity-detail {
  max-width: 32ch;
  white-space: normal;
  overflow-wrap: anywhere;
}
.identity-detail .muted { font-size: 12px; }
</style>
