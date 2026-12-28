import { refreshAfterCommit } from "../../composables/workspaceActions";
import { tr } from "../../i18n.ts";
import { ref, type Ref } from "vue";
import type { Request } from "../../request";
import { useCursorPage } from "./cursorPage";
import type { FirmwareEntry } from "./ota";

export function useFirmwareUpload(
  request: Request,
  uploadOrigin: string | undefined,
  signal: AbortSignal,
  notice: Ref<string>,
) {
  const {
    items: releases,
    next: nextFirmware,
    load: loadFirmware,
  } = useCursorPage<FirmwareEntry>(request, "firmware");
  const file = ref<File>();
  const imageFile = ref<File>();
  const upload = ref(false);
  async function publish() {
    if (!file.value) return;
    if (file.value.size > 32768) throw Error(tr('清单超过 32 KiB'));
    const manifest = JSON.parse(await file.value.text());
    if (upload.value) {
      const image = imageFile.value;
      if (!image || image.size !== Number(manifest.size) || !/^[0-9a-f]{64}$/.test(manifest.sha256))
        throw Error(tr('固件文件长度或清单摘要无效'));
      const ticket = await request<{ url: string }>("uploads", "POST", manifest);
      const destination = new URL(ticket.url);
      if (
        !uploadOrigin ||
        destination.origin !== new URL(uploadOrigin).origin ||
        destination.protocol !== "https:" ||
        destination.username ||
        destination.password
      )
        throw Error(tr('上传地址须属于配置的对象存储域名'));
      const checksum = btoa(
        String.fromCharCode(
          ...(manifest.sha256.match(/../g) as string[]).map((h) => parseInt(h, 16)),
        ),
      );
      const res = await fetch(destination, {
        signal,
        method: "PUT",
        body: image,
        credentials: "omit",
        referrerPolicy: "no-referrer",
        redirect: "error",
        headers: { "x-amz-checksum-sha256": checksum, "If-None-Match": "*" },
      });
      if (!res.ok)
        throw Error(
          tr('固件上传失败（HTTP ') + res.status + tr('）。请核对上传地址、对象是否已存在及校验和。'),
        );
      upload.value = false;
      imageFile.value = undefined;
    }
    await request("firmware", "POST", manifest);
    notice.value = tr('固件清单已验签并登记');
    await refreshAfterCommit(() => loadFirmware());
  }

  return { releases, nextFirmware, loadFirmware, file, imageFile, upload, publish };
}
