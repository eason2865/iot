import { locale, tr } from "./i18n.ts";
import { LosslessNumber, parse, stringify } from "lossless-json";

export type RequestOptions = string | { method?: string; lossless?: boolean; signal?: AbortSignal; onHeaders?: (headers: Headers) => void };

export type Request = <T>(
  path: string,
  options?: RequestOptions,
  body?: unknown,
  idempotencyKey?: string,
) => Promise<T>;

// Keep ordinary integers (notably telemetry timestamps) usable by date formatters.
// All other numeric tokens retain the exact digits and scale sent by the API.
function parsePayloadNumber(token: string) {
  const n = Number(token);
  return Number.isSafeInteger(n) && String(n) === token ? n : new LosslessNumber(token);
}

export function formatPayload(value: unknown, indent?: number) {
  return stringify(value, null, indent);
}

export function createConsoleRequest<S>(session: { value: S | undefined }): Request {
  return async function request<T>(
    path: string,
    options: RequestOptions = "GET",
    body?: unknown,
    key?: string,
  ): Promise<T> {
    const { method = "GET", lossless, signal, onHeaders } =
      typeof options === "string" ? { method: options } : options;
    const requestingSession = session.value;
    const payload = body instanceof Blob ? body : JSON.stringify(body);
    const res = await fetch("/console/api" + path, {
      method,
      signal,
      headers: {
        "Content-Type": payload instanceof Blob ? payload.type : "application/json",
        "Accept-Language": locale,
        "X-Console-Request": "1",
        ...(key ? { "Idempotency-Key": key } : {}),
      },
      body: payload,
    });
    if (!signal?.aborted) onHeaders?.(res.headers);
    if (!res.ok) {
      if (
        res.status === 401 &&
        !signal?.aborted &&
        (path !== "/session" || method === "GET") &&
        requestingSession === session.value
      )
        session.value = undefined;
      const text = await res.text();
      let message = text;
      try {
        message = JSON.parse(text).error || text;
      } catch {
        /* plain text error */
      }
      throw Object.assign(Error(tr(message.trim()) || String(res.status)), { status: res.status });
    }
    if (res.status === 204) return undefined as T;
    if (lossless) return parse(await res.text(), undefined, parsePayloadNumber) as T;
    return res.json();
  };
}
