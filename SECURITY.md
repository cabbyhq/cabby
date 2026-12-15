# Security policy

## Reporting a vulnerability

Report suspected security bugs only through
[GitHub Private Vulnerability Reporting](https://github.com/cabbyhq/cabby/security/advisories/new).
Do not open public GitHub issues, discussions, or pull requests for suspected security bugs.

Include the following in your private report.

- The output of `cabby --version`, your operating system and CPU architecture.
- Your deployment topology, including proxies, Cabby nodes, brokers and RPC backends.
- The relevant configuration and command-line flags. **Redact all secrets, including
  passwords in URLs**, from configuration, logs and examples.
- A minimal reproducer with the steps to run it, the expected and observed behavior
  and the security impact.

## Supported versions

| Version | Security fixes |
| --- | --- |
| `0.8.x` (current release) | Supported until `0.9.x` is released |
| `0.9.x` (release candidate) | Supported until `1.0.0` is released |
| Latest `1.x` minor release | Supported |
| Earlier releases | Not supported — upgrade to the latest release |

Once `1.0.0` is released, security fixes target only the latest `1.x` minor release line (older minors and `0.x` releases are no longer supported).

## In scope

- The Cabby server binary and its WebSocket, SSE, Durable Streams, Pusher and HTTP wire parsers.
- Authentication, including JWT, HMAC and signed-stream checks.
- Origin and CORS checks, and TLS certificate and hostname verification.
- Cabby's broker persistence and file permissions.

## Out of scope

- Access explicitly allowed by unauthenticated modes such as `--public` or `--noauth`.
- Missing hardening on a reverse proxy.
- Bugs confined to external brokers or user applications.
- Reports without a reproducer.

## Response and disclosure

These are best-effort targets. They do not constitute a service-level agreement (SLA).
We aim to acknowledge a report within 5 business days and provide a triage update within
14 days of receipt. The coordinated disclosure window is 90 days from the report.
Once a fix is released, we can agree with the reporter to disclose earlier.
