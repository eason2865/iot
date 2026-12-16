<script setup lang="ts">
import { tr } from "../../i18n.ts";
import { onMounted, ref } from "vue";
const props = defineProps<{
  save: (input: {
    deviceId: string;
    productId: string;
    secret: string;
  }) => Promise<void>;
}>();
const emit = defineEmits<{ close: [] }>();
const modal = ref<HTMLDialogElement>(),
  deviceId = ref(""),
  productId = ref(""),
  secret = ref(""),
  busy = ref(false),
  error = ref("");
onMounted(() => modal.value?.showModal());
async function submit() {
  if (busy.value) return;
  busy.value = true;
  error.value = "";
  try {
    await props.save({
      deviceId: deviceId.value,
      productId: productId.value,
      secret: secret.value,
    });
    secret.value = "";
  } catch (e) {
    error.value = e instanceof Error ? e.message : tr('注册失败');
  } finally {
    busy.value = false;
  }
}
</script>
<template>
  <dialog
    ref="modal"
    class="registration"
    aria-labelledby="register-title"
    @cancel="busy && $event.preventDefault()"
    @close="emit('close')"
  >
    <form @submit.prevent="submit">
      <h2 id="register-title">{{ tr('注册设备') }}</h2>
      <label
        >{{ tr('设备 ID') }}<input
          v-model.trim="deviceId"
          required
          autofocus
          maxlength="64"
      /></label>
      <label>{{ tr('产品 ID') }}<input v-model.trim="productId" required /></label>
      <label
        >{{ tr('设备密钥（16～72 个 UTF-8 字节）') }}<input
          v-model="secret"
          type="password"
          required
          autocomplete="new-password"
      /></label>
      <p v-if="error" role="alert">{{ error }}</p>
      <div class="form-actions">
        <button type="button" :disabled="busy" @click="modal?.close()">
          {{ tr('取消') }}</button
        ><button class="primary" :disabled="busy">
          {{ busy ? tr('正在注册…') : tr('确认注册') }}
        </button>
      </div>
    </form>
  </dialog>
</template>
