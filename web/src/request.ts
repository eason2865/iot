export type Request = <T>(
  path: string,
  method?: string,
  body?: unknown,
  idempotencyKey?: string,
) => Promise<T>;

export function createConsoleRequest<S>(session: { value: S | undefined }): Request {
  return async function request<T>(
    path: string,
    method = "GET",
    body?: unknown,
    key?: string,
  ): Promise<T> {
    const requestingSession = session.value;
    const payload = body instanceof Blob ? body : JSON.stringify(body);
    const res = await fetch("/console/api" + path, {
      method,
      headers: {
        "Content-Type": payload instanceof Blob ? payload.type : "application/json",
        "X-Console-Request": "1",
        ...(key ? { "Idempotency-Key": key } : {}),
      },
      body: payload,
    });
    if (!res.ok) {
      if (
        res.status === 401 &&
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
      throw Error(message.trim() || String(res.status));
    }
    return res.status === 204 ? (undefined as T) : res.json();
  };
}
