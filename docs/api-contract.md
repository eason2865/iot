# Management API contract

## Resources and identity

The browser console encodes alarm, alarm rule, audit event and failed delivery IDs as decimal strings. Use strings for `replacesId` and for alarm, rule and delivery pagination cursors. An empty `next` ends pagination. Preserve the digits verbatim, including values above JavaScript’s safe integer range.

Management REST resources under `/api/v1/tenants` require `Authorization: Bearer <token>`. The gateway serves `/healthz`, `/readyz` and `/schemas/mqtt-envelope.json` publicly. The browser console uses a session cookie. Field collectors use device credentials for the separate profile API. A tenant token must match the tenant in the path;
the global administration token can access every tenant. Path identities are
parsed once for authorization and reused by the handlers. `tenantId` is never
accepted in a query or write body. For an existing device, `deviceId` is also
in the path; creating a device takes its new `deviceId` in the body. Device registration, batch import and credential rotation require a device secret of 16–72 UTF-8 bytes.

| Method | Path | Body / query |
| --- | --- | --- |
| POST | `/api/v1/tenants` | `{ "id": "t", "name": "Factory" }`; global token |
| GET | `/api/v1/tenants` | `pageSize`, `cursor`; global token |
| GET | `/api/v1/tenants/{tenantId}/overview` | Device count, command count and failed/timeout/expired count for commands created in the rolling 24-hour window, plus 24 hourly telemetry counts by receipt time. `windowStart` is inclusive. |
| POST | `/api/v1/tenants/{tenantId}/devices` | `{ "deviceId": "d", "productId": "p", "secret": "<unique-device-secret>" }` |
| GET | `/api/v1/tenants/{tenantId}/devices` | `pageSize`, `cursor`; tenant-scoped |
| GET | `/api/v1/tenants/{tenantId}/devices/{deviceId}` | None |
| GET | `/api/v1/tenants/{tenantId}/devices/{deviceId}/status` | None |
| POST | `/api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry` | `msgId`, Unix milliseconds `ts`, `type`, `version`, object `payload` |
| GET | `/api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry` | `pageSize`, `cursor`, `startTime`, `endTime`, `type`, `sort` |
| POST | `/api/v1/tenants/{tenantId}/devices/{deviceId}/commands` | `{ "payload": { "switch": "on" }, "ttlSeconds": 60 }`; optional `Idempotency-Key` header |
| GET | `/api/v1/tenants/{tenantId}/commands` | `pageSize`, `cursor`, `deviceId`, `status`, `startTime`, `endTime`, `sort` |
| GET | `/api/v1/tenants/{tenantId}/devices/{deviceId}/commands` | Same filters except `deviceId`, which is fixed by the path |
| GET | `/api/v1/tenants/{tenantId}/commands/{commandId}` | None |
| POST | `/api/v1/tenants/{tenantId}/devices/{deviceId}/commands/{commandId}/acknowledgements` | Execution result described below |

## Input rules

- Bodies contain exactly one JSON object. Unknown fields, duplicate keys,
  duplicate case variants of top-level DTO keys, invalid UTF-8, unpaired Unicode
  surrogates, NUL and JSONB-incompatible numbers are rejected. JSON nesting is
  capped at 128 levels for REST and command/result objects. Payload object keys
  remain case-sensitive. HTTP bodies are limited to 1 MiB.
- Unknown query keys, repeated query keys, empty explicit values, malformed
  percent encoding and repeated or empty `Idempotency-Key` headers return 400.
  Omit the header to create a command without an idempotency key.
- Tenant/device identifiers keep the MQTT identity constraints: 1–64 UTF-8
  bytes, excluding the path segments `.` and `..`. They cannot contain control
  characters, leading/trailing whitespace or `/#+`. Tenant
  identifiers additionally forbid `:`. Commas are valid. Set the Worker scope
  with a JSON array such as `DEVICE_WORKER_TENANT_IDS='["west,plant",","]'`
  for those two exact tenants. Omit the variable to serve all tenants.
  Invalid or missing gRPC identities are
  `InvalidArgument` as well.
- Tenant `name` is 1–256 UTF-8 bytes, cannot be blank or contain control
  characters. `productId` matches `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`.
  Existing oversized metadata remains readable under the existing page budget;
  it is not rewritten or deleted.
- Published measurement keys cannot be `.`, `..` or the reserved `offline`.
  Modeled values must be JSON numbers within the measurement bounds. Nonzero
  values that underflow to zero in double precision are rejected at ingestion.
- Telemetry `payload` must be an object. Command `payload` must be an object
  when supplied; omission explicitly means `{}`. `null`, arrays and scalars
  are rejected. The raw command API accepts device-specific JSON. In alert chat, the gateway validates the command and its parameters against the device’s published model version.
- Telemetry POST returns 202 with the stored record for a new message or a
  duplicate whose raw data is still online. Both can publish the original
  record to Kafka. If only the archived receipt remains for the tenant,
  device and message ID, the request succeeds with 204 and no body. The
  gRPC response omits `record`. MQTT also acknowledges this duplicate
  without publishing another event. Deduplication ends when the receipt expires.
- Command creation returns 201. A command
  accepts an integer `ttlSeconds` from 1 to 86400. Omission defaults to 300
  seconds. Explicit `null` returns 400. The server fixes
  `expiresAt` at creation. Retrying the same tenant-scoped idempotency key
  returns the original deadline. A different device, JSONB payload or effective
  TTL returns 409. The management API allows six seconds for the HTTP handler.
  If Core reports temporary unavailability, the gateway retries a keyed command
  once within the original five-second RPC budget. After a local circuit
  rejection it waits 3–3.5 seconds before retrying to let failures age out
  and stagger concurrent attempts. It never automatically
  retries an unkeyed RPC. While waiting for an exclusive device lock to clear,
  Core releases the database connection and retries the admission check within
  the same deadline. A timeout or truncated response can follow a committed
  write. Reuse the same key and parameters when retrying from the client.
- Dispatch and MQTT delivery admission both require an unexpired command.
  When the window closes, an in-flight publish can finish under its lease.
  If no worker claims a publication, the dispatcher can retry with the same ID
  once the publication has waited 30 seconds by default and the dispatch window is still open.
  Kafka `iot.command` notices carry `id`, `tenantId`, `deviceId` and `dispatchAttempts`.
  Dispatch sequences start at one. The last active publication lease still
  protects the command from retry exhaustion. Retry backoff after a failed
  publish does not extend that lease. The worker reads the payload from
  PostgreSQL at delivery admission. It waits for an open MQTT
  connection and active ACK subscriptions before claiming a delivery lease.
  It checks expiry and revocation when it claims the lease. A disconnect
  after admission leaves the lease in effect. If there is too little time
  left to publish safely, the worker skips the send and commits the notice.
  The dispatcher recovers the durable lease under the same retry limits.
  Any outstanding Kafka notification for the current delivery can claim the
  lease, even if a newer reminder has already been published. One claim
  consumes all those notifications. Only a new dispatch after lease recovery
  can start another attempt. Reaching the reminder limit leaves previously
  published notifications eligible until the dispatch window closes.
  A pending command that reaches its deadline without a delivery lease becomes
  `expired` with audit reason
  `dispatch_window_elapsed`. If an attempt remains unconfirmed after the lease
  and dispatch window end, the command becomes `timeout` with
  `timeoutReason: "delivery_unknown"`. For revoked or exhausted attempts,
  the same timeout applies once both the lease and the configured ACK grace
  period have elapsed, even before dispatch expiry. Grace starts at the most
  recent MQTT delivery admission. Requeueing, publishing a Kafka reminder or
  revoking delivery does not restart it. PostgreSQL checks these
  limits under the command lock when recording the broker confirmation or
  device ACK. A late broker confirmation cannot reopen the command, even
  before the next sweep. A timely confirmation starts a separate ACK deadline.
  Missing that deadline produces `timeoutReason: "ack_deadline_elapsed"`.
  Check for a late result before sending another command.
- The MQTT downlink carries the same UTC `expiresAt`. Devices should synchronize
  their clocks, deduplicate by command ID and reject stale new actions with
  `failed` and `COMMAND_EXPIRED`. A duplicate of an executed command must
  return its original result.

## Filtering and cursors

- `pageSize` is optional (default 50). An explicit value must be an integer
  between 1 and 100; `0` and empty strings are errors. gRPC's omitted scalar
  page size is still represented by 0 and uses the default.
- `startTime` / `endTime` are RFC3339 timestamps with an explicit offset and at
  most millisecond precision, for example `2026-10-26T08:00:00.123+08:00`.
  URL-encode `+` as `%2B` in query strings. Bounds are `[startTime, endTime)`;
  when both exist, start must be strictly before end.
- Telemetry filters and sorting use device event time `ts`, not receive time.
  Command filters and sorting use `createdAt`. `sort=desc` is the default;
  `asc` is supported. Timestamp and message/command ID form the stable keyset.
  Devices use ascending device ID; tenants use ascending tenant ID.
- List responses are `{ "items": [], "nextCursor": "..." }`, limited by both
  count and the existing 2 MiB response budget. Use only `nextCursor` to decide
  whether another page exists. An absent or empty next cursor means completion.
- Telemetry/command cursors bind resource type, tenant, device, time bounds,
  filter values and sort direction. Keep these parameters unchanged between
  pages; a cursor from another scope returns 400. Device cursors bind tenant.
  Cursors are opaque pagination positions, not authorization credentials or
  snapshot isolation. Changing command status during a traversal changes the
  current matching set.
- Command `status` accepts `created`, `published`, `sent`, `acked`, `failed`,
  `timeout` and `expired`. Unknown values are rejected. `type` follows telemetry field bounds.

## Execution results

REST acknowledgement body:

```json
{
  "status": "failed",
  "errorCode": "MOTOR_BLOCKED",
  "payload": { "reason": "jammed" }
}
```

- `status` is required and must be `acked` (device-reported success) or `failed`
  (device-reported failure). A successful result cannot carry `errorCode`.
  A failure may omit the error code; supplied codes are at most 64 UTF-8 bytes,
  without controls or leading/trailing whitespace.
- Result `payload` is an object, default `{}`, with both raw and expanded JSONB
  budget of 64 KiB. It is distinct from the command's input `payload`.
- The command state, full result in `commands.result`, ACK summary in
  `command_ack` and audit event commit atomically. The ACK and event keep
  the outcome and optional error code. Read the device payload from the
  command. Command responses and list items expose optional `result` with
  `status`, `errorCode` and `payload`.
- The first result requires a delivery attempt reserved by the worker. Before that,
  REST returns 409 and MQTT discards the result without issuing an execution receipt.
  A fast result can arrive while the broker confirmation is still in flight.
- Repeating the same result is idempotent and returns 200 with no additional
  ACK or audit event. A different result after a recorded result returns 409.
  A result received at or after a sent command’s deadline records a timeout
  even if the expiry scan has not run. For either timeout reason, a late
  result preserves the timeout and records a single `late_ack` event.
  Dispatch failures and expirations without a delivery attempt cannot
  accept an execution result.
- MQTT ACKs retain `commandId`, `tenantId`, `deviceId` matching the source topic,
  and require the same `status`/`errorCode`/`payload` fields. The worker acknowledges malformed ACKs, unknown or unattempted commands and conflicting
  results to the broker and discards them. For accepted ACKs it acknowledges
  the broker after the result commits to PostgreSQL or a retryable storage
  failure has been recorded in the DLQ. DLQ replay retains
  the full result and applies it directly, without another device action.
  Subscribe to `tenant/{tenant}/device/{device}/ack-receipt` at QoS 1 before
  sending results. Store each execution result durably and republish the same
  ACK on reconnect and periodically until this topic returns its
  `{"commandId":"…"}` receipt. Only a committed result generates this receipt,
  including on duplicate submission. Stop periodic retries on receipt. Retain the
  result for duplicate downlinks and resend it without executing the command again.
- The worker reserves the command in PostgreSQL before MQTT publication.
  Disabling or revoking a device cancels commands whose publication has not
  been admitted. An admitted command can still finish and report a result.
  It receives no further delivery attempts after disable or revocation and
  times out if no device result arrives within the ACK window.
- After an abandoned delivery lease expires, active devices can receive
  another attempt with the same command ID. Devices must deduplicate command IDs.
  A device-reported `acked` result is not independent proof of physical success.

## Console roles and permissions

Console session permissions apply per tenant. The [catalog](../internal/iam/permissions.json) lists each ID, preset, Chinese and English labels, and required read permissions. `GET /console/api/session` returns each tenant’s effective role and direct permission union. Required reads are derived from the catalog. The standalone management token API has its own access checks.

With a persistent directory, a personnel administrator can use `GET /console/api/accounts` to read role definitions and original account assignments. Create a role with `POST /console/api/roles` and a JSON body such as `{"name":"dispatch","permissions":["command:send"]}`. Use `PUT /console/api/roles/{name}` with the same name, current revision and new permissions. DELETE on that path takes the name and revision. Remove assignments before deletion.

When saving an account, include the selected role names in `access.tenants.{tenant}.roles`, optional direct grants in `permissions`, and the reviewed versions in a top-level `roleRevisions` map keyed by role name. A stale role or account returns 409. A changed role invalidates affected sessions. Requests without the required action permission return 403.

## Device access profiles

The console reads or replaces a profile at `/console/api/tenants/{tenant}/devices/{device}/access` (GET or PUT). Updating it requires `device:access`. The product ID must match the registered device. Modeled devices validate register mappings against their bound version. Unmodeled devices can map arbitrary valid measurement names. Send the revision from GET on every PUT. A stale revision returns 409. A switch to Modbus requires all pending commands and OTA targets to finish. Modbus profiles allow telemetry collection only.

```json
{"revision":0,"productId":"energy-storage","protocol":"modbus-tcp","unitId":1,"registers":[{"metric":"soc","address":0,"table":"holding","encoding":"uint16","scale":0.1}]}
```

Use `{"revision":0,"productId":"energy-storage","protocol":"mqtt"}` for native MQTT. The site collector retrieves its own profile with GET on `/device-api/v1/tenants/{tenant}/devices/{device}/access`, using HTTPS Basic authentication (tenant ID and device secret). The profile contains model mappings. The edge installation supplies the fieldbus endpoint. Devices use MQTT for shadow synchronization. [Edge configuration](modbus-edge.md) · [Shadow topics](console.md#接入协议与设备影子)

After publishing, POST to `/device-api/v1/tenants/{tenant}/devices/{device}/telemetry/receipts` with the same device credentials and JSON such as `{"messageIds":["m1","m2"]}`. Supply 1–128 IDs. The response separates accepted IDs from permanent model rejections, for example `{"messageIds":["m2"],"rejected":{"m1":"invalid product model input: soc"}}`. Both outcomes are durable and scoped to the authenticated device. Remove those IDs from the queue and report each rejection. Keep unlisted IDs queued, including after an HTTP or storage failure. TDengine completion is tracked separately.

Both device endpoints return HTTP 401 for invalid or revoked credentials. HTTP 503 indicates a temporary service failure. Retry the request with the same credentials.

MQTT telemetry may carry `backfill: true` for buffered samples. Omission or `false` means ordinary reporting. The flag must be a boolean. Null, duplicate keys and ambiguous casing are rejected. Management telemetry lists include `backfill: true` on historical records. A missing flag means live processing was allowed. For `mqtt.kafka` dead letters, `receivedAt` is the original server receipt time and `occurredAt` is the publication failure time. Replay requires the former and defaults to historical processing without an existing receipt. The inbox preserves the event timestamp, applies normal message-ID deduplication and records receipt time. Historical delivery bypasses live status, latest-value and alarm transitions. The same rule applies to samples from a previous device activation. The platform captures the activation version and receipt time from PostgreSQL. Devices do not supply the version. If the first activation check fails, retries and Kafka recovery treat the sample as historical. In a batch, this applies to each sample without a confirmed snapshot. Samples with a snapshot retain their original activation version and receipt time on fallback. An explicit denial for an unknown, disabled, retired or revoked device prevents forwarding the new sample to Kafka. Kafka recovery checks millisecond timestamps against the original server receive time, from 2000-01-01 UTC through five minutes after receipt. [Edge operation](modbus-edge.md)

## Product models and fleet operations

A console session with `fleet:view` can list its tenant's model versions at
`GET /console/api/tenants/{tenant}/fleet/models`. A session with the
`model:publish` permission can publish a model to the same resource with POST.

```json
{"id":"fleet-terminal","label":"Vehicle terminal","version":1,"metrics":[{"key":"speedKmh","label":"Speed","unit":"km/h","min":0,"max":120}],"commands":[{"name":"capture","parameters":[{"key":"samples","min":1,"max":8}]}]}
```

The model list returns `{items, hasMore}` with up to 50 summaries (id, label, version, `supportsOta` and metric display names), ordered by product ID and descending version. Continue with the last item's `afterProduct` and `afterVersion`. Read a full definition at `GET /console/api/tenants/{tenant}/fleet/models/{product}/versions/{version}`.
The energy sites endpoint (`GET .../fleet/sites`) uses the same page envelope, up to 100 groups, and the last group's `afterSite` and `afterProduct`. Read a single alarm at `GET .../fleet/alarms/{alarm}` after confirming it.

Published definitions are immutable. Versions start at 1 and increment per
tenant and product. Retry a publication with the same version and definition if the
response is lost. An identical retry returns 204, including after later versions
have been published. A different definition at an existing version or a skipped version returns 409.
The built-in product IDs `connected-vehicle`, `energy-storage` and `virtual-power-plant` are reserved. The tenant catalog can store up
to 100 published versions with up to 32 numeric measurements each.

Single and bulk registration bind the latest available version to the device.
The fleet device response includes `modelVersion`. Version zero identifies a device
that accepts raw JSON telemetry without a published model. To use model-based
history and rules, publish the model before registering the device. Declared numeric
fields are checked whenever supplied. Additional payload fields remain available as raw telemetry.

Fleet device lists and details return a positive `revision`. Include that revision when sending a PATCH to `/console/api/tenants/{tenant}/fleet/devices/{device}` for a site, lifecycle or credential change, for example `{"revision":1,"siteId":"west"}`. A successful edit increments the revision. Missing versions return HTTP 400. On HTTP 409, reload and compare changes before resubmitting. This revision is independent of the access profile and device shadow.

A threshold rule uses receipt time. A gap longer than the configured duration restarts its timer. Late live measurements within twice the duration of the latest measurement for that rule can reconnect or split the pending interval. Earlier activations, historical records and data before rule creation are excluded. Previously emitted events remain in the audit history.

Under `/console/api/tenants/{tenant}/fleet`, the `/devices/{device}/history`
resource accepts `metric`, `from`, and `to` with optional `format=csv` or
`clock=received`. By default the history and CSV export use device time and include backfill. The receipt-time view used for alert evidence includes only samples admitted to live processing.

Both PostgreSQL and TDengine convert each numeric measurement to double precision before averaging. History charts and CSV exports can round integers outside the exact range of this representation (±2^53). Use the original telemetry payload for exact integer values.

GET `/rules` returns up to 50 active rules in `items`, ordered by ID. Pass the returned `next` value as `after` for the next page. To look up the current rule for one condition, supply `productId`, `modelVersion` and `metric` together. POST `/rules` accepts `productId`, `modelVersion`,
`metric`, `threshold`, `direction`, and `durationSeconds`. An omitted model
version selects the latest. Rules evaluate only devices bound to that version. Disabling a device or revoking its credentials resets threshold timers. The first out-of-range sample after reactivation starts a new interval. Existing alarms stay open until recovery, retirement or rule replacement. To correct a rule, POST its replacement with the current `replacesId`. Replacement closes active alarms and emits a `rule_replaced` notification. Historical alarms retain the original rule.
[Console workflow](console.md#产品物模型)

## Deployment

Initialize an empty PostgreSQL database once with [db/init.sql](../db/init.sql). The [deployment guide](production-deployment.md#production-overlay-and-database-releases) covers the separate runtime roles for business data, the console and the alert queue. Services and replay tools run without schema creation privileges.

## Ops Agent

The optional `ops-agent` serves its own HTTP API on port 8084. The operator credential is bound to one tenant in `OPS_TENANTS`. Its separate management credential is registered in `MANAGEMENT_COMMAND_READ_TOKENS` on the gateway. This credential permits only the single-command GET for that tenant. The agent verifies the returned tenant and command before querying any other service.

```http
POST /api/v1/tenants/factory/commands/0190bafd-075a-7000-8000-000000000001/diagnoses
Authorization: Bearer <operator-token>
Content-Type: application/json

{"question":"Which stages completed before the ACK timeout?"}
```

An empty body or `{}` requests the default diagnosis. The optional question accepts up to 512 Unicode characters. Unknown fields, duplicate fields and query parameters return 400. Each POST performs a fresh read. No command or diagnosis record is created.

| Response field | Meaning |
| --- | --- |
| `command` | Authorized command ID, tenant ID, status, creation time and latest update time |
| `finding` | Deterministic interpretation of the persisted command status |
| `metrics` | State, query time and, when available, whether all observed worker scrape targets were up. Fleet-level context at the last command update |
| `trace` | Source state and matching command stages ordered by start time, with duration in milliseconds and span status |
| `modelStatus`, `modelAdvice` | Model availability and optional generated advice, separate from verified evidence |

Source states are `ok`, `disabled`, `unavailable`, and (for queries) `no_data`. Trace results can also be `partial` when the search window or result cap was exceeded. For a persisted timeout or expiry, the agent also searches for the corresponding `command.timeout` or `command.expired` span if the initial search misses it. Both searches use the same command ID, time window and shared deadline. When this fallback is needed and only one search yields stages, the response retains that evidence and reports `partial`. Tempo searches up to 24 hours around the command, eight traces and 64 spans per span set. Export latency, sampling and retention can yield no data. Prometheus uses the fixed `min(up{job="device-worker"})` instant query. A successful scrape does not establish device connectivity.

HTTP 401 covers an invalid operator credential or tenant mismatch. An authorized lookup of a missing command returns 404. HTTP 502 indicates that command evidence could not be verified. HTTP 429 indicates eight diagnoses are already in flight on that replica. Optional upstream failures return 200 with the available evidence. The unauthenticated `GET /healthz` checks the agent process.

## Grafana webhook

`POST /api/v1/webhooks/grafana` accepts Grafana's standard grouped notification with the dedicated `OPS_GRAFANA_TOKEN` in the Authorization Bearer header. Each supported alert needs `fingerprint`, `startsAt`, `status` and labels identifying a shipped rule. Resolved alerts also need `endsAt`. The endpoint accepts up to 128 instances and 1 MiB per untruncated group. A tenant credential cannot enqueue an alert. No command ID is required.

HTTP 202 confirms durable acceptance of the supported instances, including already accepted duplicates. HTTP 204 indicates that the group has no supported instances. Grafana’s DatasourceNoData and DatasourceError notifications follow the original notification path even when they carry a supported rule label. Invalid notifications return 400, invalid credentials return 401, and a queue write failure returns 503. Optional evidence and model failures are reported in the asynchronous supplement. See the [deployment guide](production-deployment.md#automatic-grafana-alert-analysis).

## Alert conversation actions

For a platform operator, `GET /console/api/alerts` returns the latest 50 alert events. The alert's `status` tracks firing or resolution. The separate `delivery` field describes the supplement.

| Delivery | Meaning |
| --- | --- |
| `console` | No external destinations were configured. |
| `pending` | At least one destination still needs to acknowledge delivery. |
| `delivered` | All configured destinations acknowledged delivery. |
| `exhausted` | The retry budget ran out with outstanding destinations. |
| `unknown` | The final lease expired without a recorded outcome. Check the destinations before sending again. |

`pendingChannels` lists destinations without a recorded acknowledgement.

Each item's `report` is `null` until analysis is available. The report object contains `evidence` (window timestamps `start` and `end`, measure name `measure`, Prometheus result `metric` and Tempo result `traces`), `modelStatus` and optional `advice`. Follow-up requests use the observed evidence separately from model suggestions.

The console accepts `POST /console/api/tenants/{tenant}/alerts/{id}/messages` with alternating user and assistant messages and the latest user question last. An authenticated platform operator with access to that tenant receives an answer, an observed tool result, or a preview for a shadow update or a device command. The gateway resolves the tenant independently of the model. Each preview includes the target, operation ID, expiry and a signed token. The device command contract is selected by tenant, product and the version bound at registration. Every declared parameter is required. Integer limits are inclusive. Enumerations use a nonempty array of string `choices`.

After user confirmation, `POST /console/api/tenants/{tenant}/alerts/{id}/confirmations` takes `{"token":"<preview token>"}`. A shadow update returns the operation ID and desired shadow version. A device command returns its `id` and `status`; GET the tenant command resource for subsequent device results. A stale version returns 409, an expired preview returns 410, and missing permissions or a mismatched signature or scope returns 403. Read the device shadow to check its reported version and synchronization status.

Under the same tenant and alert path, GET `logs` returns bounded, sanitized pod log events and GET `dead-letters` returns a stage summary and expandable record metadata. The gateway retrieves the stored alert window from the Agent and filters by Kafka record timestamp (`writtenAt`). The original failure time (`at`) can precede the window. Records can arrive out of timestamp order. The response text indicates partial results when the scan reaches its limits of 16 partitions, 128 records or 25 matches. Post-admission failures (`command.topic`, `command.encode` and `command.mqtt`) are diagnostic only. The dispatcher issues a new notification for eligible retries. POST a returned `ref` object to `replay-previews`, then POST the signed token to `confirmations`. Kafka offsets are decimal strings. A completed replay returns `completed: true` after Kafka or Core acknowledges it. With `completed: false` the reservation exists and the result needs reconciliation. No subsequent confirmation sends that row again.

## Outbound webhooks

| Sender | Request and credentials | Receiver acknowledgement and deduplication |
| --- | --- | --- |
| Ops Agent | HTTPS POST to `OPS_REPORT_WEBHOOK_URL` with optional Bearer authentication. JSON contains `eventId`, `alert`, `summary` and `analysis`. The alert includes the rule, service, status, UTC event time and optional stage. | Return 2xx after accepting the report. Use the body’s `eventId` to deduplicate retries. Firing and resolution have distinct IDs. [Report example](production-deployment.md#report-webhook) |
| Device worker | HTTPS POST to `FLEET_WEBHOOK_URL` for `FLEET_WEBHOOK_TENANT`. JSON contains a numeric `id`, an `event` of `opened`, `recovered`, `rule_replaced` or `retired`, and device alarm `data`. When a delayed live sample invalidates an offline alarm, `recovered` includes `data.reason=delayed_telemetry` and the correction timestamp. Retirement closes active alarms with `data.reason=device_retired` and the closure timestamp in `data.at`. The alarm directory exposes `retiredAt` for this closure and `recoveredAt` for a measured recovery. Verify `X-IoT-Signature` against the exact request bytes using HMAC-SHA256. | Return 2xx after accepting the event. The `Idempotency-Key` header contains its decimal `id`. [Device alarm setup](console.md#业务告警和-webhook) |

Each Worker runs four senders. Each sender claims one event at a time, up to 32 events per batch. A delivery cycle allows eight attempts per event. The final attempt remains pending until its lease ends or delivery succeeds.

The console lists exhausted device alarm deliveries at `GET /console/api/tenants/{tenant}/fleet/webhook-failures`. The response contains up to 50 `items` ordered by descending event ID. Each item has string `id` and `alarmId`, `event` (`opened`, `recovered`, `rule_replaced` or `retired`) and `createdAt`. Pass the nonempty string cursor as `?before={next}` for the next page. Keep IDs as decimal strings in browser clients. A user with `webhook:retry` can queue another delivery cycle with `POST /console/api/tenants/{tenant}/fleet/webhook-failures/{id}/retries`. A 204 response means queued. A 409 means there is no eligible exhausted event for that tenant and ID. Redelivery uses the original ID and signed body. The receiver can use event IDs to order late retries of earlier alarm transitions.

Forecast profiles require an IANA `timeZone`. Storage settings require an ISO currency code in `currency`. A day may span 23 or 25 hours. Use the returned start, interval and forecast length to reconstruct the time axis. Console requests use `Accept-Language: en` or `zh-CN` for interactive answers.

Measurement forecasts, immutable storage plans, review and optional model APIs are documented in [Measurement insights](measurement-insights.md).

### Vehicle report and questions

Under `/console/api/tenants/{tenant}/fleet/devices/{device}/vehicle`, POST to `/report` with a local calendar date and IANA time zone, for example `{"date":"2026-12-07","timeZone":"America/Los_Angeles","plannedKm":100,"reservePct":20}`. Omit planned distance to skip the trip estimate. The report uses the model version bound to the device. It requires `speedKmh` (km/h) and `odometerKm` (km) and includes `tractionBatterySocPct` and `fuelLevelPct` only when defined in percent. The report includes daily readings, observed distance, gaps, low-charge coverage and overlapping alarms. The optional estimate uses the most recent charge from the last 15 minutes and seven days of paired odometer and charge readings, independent of the report date. Missing optional measurements and distance estimates are omitted. An unavailable estimate includes a reason.

POST to `/questions` with the same body and a `question` of 1–500 characters to return `{answer,evidence}`. The language model selects relevant report topics. Core formats numeric answers and trip advice from the returned evidence, including when a model responds with unstructured text. Reading the report requires `fleet:view`. Questions require `vehicle:ask` and the shared language model. [Vehicle workspace](console.md#车辆助手)

See the [OTA API and device integration guide](ota.md) for signed firmware releases, batched jobs, progress and reboot verification. Set `supportsOta` to true when publishing a custom model version to enable upgrades for devices registered against it. The field defaults to false. Release signing keys are scoped to tenant and product.

With `OTA_DOWNLOAD_ORIGIN` configured, the gateway reads from `S3_FIRMWARE_BUCKET` when registering a signed manifest. Leave `OTA_UPLOAD_ORIGIN` unset to accept externally uploaded objects without exposing the presigning route.

With browser uploads enabled, POST the signed manifest to `/console/api/tenants/{tenant}/fleet/ota/uploads`. Use the returned URL for a single conditional PUT within ten minutes and register the release after upload. The gateway verifies length and SHA-256 against the signed manifest. Do not store or log the upload URL.

GET `/console/api/tenants/{tenant}/fleet/archives` lists verified archive objects for the current tenant. It returns metadata only. Object downloads require separate storage access.

The optional local file endpoint is independent of the management API. It accepts HTTPS GET/HEAD under `/firmware/{tenant}/{product}/{hardware}/{version}/{filename}.bin` and supports byte ranges. The signed URL identifies the exact binary. [Local repository](ota.md#本地-s3-固件仓库)
