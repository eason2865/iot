# Security Policy

## Supported Versions

Security updates are provided for the latest released version.

| Version | Supported |
| --- | --- |
| 6.56 | Yes |

## Operations agent credentials

Issue a separate operator token and single-command read credential for each tenant. Store model credentials in the dedicated agent Secret. A configured model receives the operator’s question and sanitized evidence. Treat its output as advice. Grafana authenticates using a separate webhook token. Grant the alert worker access only to its dedicated queue and store the DingTalk robot credentials and optional report webhook bearer token in the agent Secret. Alert analysis sends the model allowlisted service and time-window evidence. Platform alert conversations span all services. Grant the account-level `platformAlerts` permission only to platform operators, and use a separate `OPS_ALERT_CONSOLE_TOKEN` for the console gateway. Before changing a sampling interval, issuing a model-defined command or replaying one dead letter, the console gateway verifies the signed preview and the operator’s current permission for the operation in the selected tenant. Pod logs require a namespace-scoped role on the gateway. The console replay table records the selected Kafka position before replay. The model has no execution credential. Report cross-tenant access, evidence leaks or any ability to bypass confirmation through the channel below.

## Console access management

Platform personnel administration and audit access are independent cross-tenant roles. Grant them explicitly. Initialize the database as its owner with [db/init.sql](db/init.sql). Use distinct runtime roles for the application, console and alert queue as described in [database setup](docs/production-deployment.md#production-overlay-and-database-releases). The gateway reads account authorization on every authenticated API request. Role and key changes invalidate preceding sessions across replicas. Console audit events include permission changes and HTTP outcomes. Treat audit records as restricted operations data.

For [OIDC sign-in](docs/console.md#oidc-统一登录), protect the client secret and session key, restrict access to the identity directory and redact callback query strings. Verify the issuer and subject before linking a local account. Profile names and email addresses carry no authorization. Console logout does not end the provider session. Disable the console account to revoke active console sessions.

## Reporting a Vulnerability

Please do not open public issues for security vulnerabilities.

Report security issues privately to the repository owner or maintainer. Include:

- A clear description of the vulnerability.
- Steps to reproduce it.
- Affected components and versions.
- Any suggested mitigation if available.

The maintainers will acknowledge the report, assess impact, and coordinate a fix before public disclosure when appropriate.

## Firmware distribution

The local S3 API and read-only download listener bind to loopback. Keep generated credentials, CA keys and firmware signing keys private. Give publishers deploy access without delete/overwrite. Device trust is pinned per tenant and product. The terminal checks the signed manifest and image digest before handing the file to the hardware installer. [OTA deployment](docs/ota.md)
