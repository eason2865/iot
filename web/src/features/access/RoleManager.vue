<script setup lang="ts">
import { ref } from "vue";
import { Pencil, Plus, ShieldCheck } from "@lucide/vue";
import { tr } from "../../i18n";
import { label, type TenantRole } from "../../permissions";
import type { Request } from "../../request";
import { submitWrite } from "../../composables/workspaceActions";
import { messageOf } from "../../workspace";
import PermissionPicker from "./PermissionPicker.vue";

const props = defineProps<{ roles: TenantRole[]; ownRoles: string[]; api: Request; busy: boolean }>();
const emit = defineEmits<{ saved: [] }>();
const modal = ref<HTMLDialogElement>();
const draft = ref<TenantRole>({ name: "", revision: 0, permissions: [] });
const saving = ref(false);
const error = ref("");

function open(role?: TenantRole) {
  draft.value = role ? { ...role, permissions: [...role.permissions] } : { name: "", revision: 0, permissions: [] };
  error.value = "";
  modal.value?.showModal();
}
async function save(remove = false) {
  if (saving.value || (remove && !window.confirm(tr("确认删除此角色？")))) return;
  const { name, revision, permissions } = draft.value;
  const path = revision ? "/roles/" + encodeURIComponent(name) : "/roles";
  saving.value = true;
  error.value = "";
  try {
    await submitWrite(() => props.api(path, remove ? "DELETE" : revision ? "PUT" : "POST",
      { name, revision, permissions: remove ? [] : [...permissions] }));
    modal.value?.close();
    emit("saved");
  } catch (cause) { error.value = messageOf(cause); }
  finally { saving.value = false; }
}
</script>

<template>
  <section class="role-panel padded">
    <div class="panel-heading">
      <h2><ShieldCheck aria-hidden="true" /> {{ tr('自定义角色') }}</h2>
      <button :disabled="busy" @click="open()"><Plus />{{ tr('新增角色') }}</button>
    </div>
    <p class="muted">{{ tr('角色可在不同租户复用。在人员授权中选择「精细授权」分配角色。') }}</p>
    <div v-if="roles.length" class="role-list">
      <div class="role-row" v-for="role in roles" :key="role.name">
        <div><strong>{{ role.name }}</strong><p class="muted">{{ role.permissions.map(label).join(' · ') }}</p></div>
        <span v-if="ownRoles.includes(role.name)" class="muted">{{ tr('请由其他管理员变更本账号') }}</span>
        <button v-else :disabled="busy" @click="open(role)"><Pencil />{{ tr('编辑角色') }}</button>
      </div>
    </div>
  </section>
  <dialog ref="modal" class="access-dialog" aria-labelledby="role-title" @cancel="saving && $event.preventDefault()">
    <form @submit.prevent="save()">
      <fieldset class="person-editor" :disabled="saving">
        <h2 id="role-title">{{ draft.revision ? tr('编辑角色') : tr('新增角色') }}</h2>
        <label class="field">{{ tr('角色名称') }}
          <input required v-model.trim="draft.name" :readonly="!!draft.revision" maxlength="64" autofocus />
        </label>
        <p v-if="draft.revision" class="muted">{{ tr('修改后，所有使用此角色的账号都需要重新登录。') }}</p>
        <PermissionPicker v-model="draft.permissions" />
      </fieldset>
      <p v-if="error" role="alert" class="error">{{ error }}</p>
      <div class="form-actions">
        <button v-if="draft.revision" type="button" :disabled="saving" @click="save(true)">{{ tr('删除角色') }}</button>
        <button type="button" :disabled="saving" @click="modal?.close()">{{ tr('取消') }}</button>
        <button class="primary" :disabled="saving || !draft.permissions.length">{{ tr('保存') }}</button>
      </div>
    </form>
  </dialog>
</template>

<style scoped>
.role-panel h2 { display: flex; gap: 8px; align-items: center; }
.role-panel p { margin: 6px 0 0; font-size: 13px; }
.role-list { max-height: 40dvh; overflow: auto; }
.role-row { display: flex; flex-wrap: wrap; align-items: center; gap: 12px; padding: 12px 0; margin-top: 12px; border-top: 1px solid var(--border); }
.role-row div { flex: 1 1 180px; overflow-wrap: anywhere; }
</style>
