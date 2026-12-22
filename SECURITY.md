# Security Policy

Relay handles job payloads, API keys, and database credentials. Please report
security issues privately and give the maintainer time to investigate and
release a fix.

## Supported versions

Relay is pre-1.0. Only the latest release tag and the `main` branch receive
security fixes. Older pre-release tags are unsupported once superseded.
There is no long-term support commitment yet.

## Reporting a vulnerability

Use **GitHub Security Advisories** for this repository: on GitHub, open the
repository's **Security** tab and choose **Report a vulnerability**
(private advisory). Do not open a public issue, pull request, or discussion
for a suspected vulnerability.

No private security email address is published. If GitHub private reporting
is unavailable to you, contact the repository owner through a private channel
listed on their GitHub profile and ask for a secure reporting route.

Include as much of the following as possible:

-   Affected version, tag, or commit SHA.
-   Component (API, worker, scheduler, backup tool, SDK, container image, or
    deployment configuration).
-   A description of the vulnerability and its expected impact.
-   Reproduction steps or a minimal proof of concept.
-   Relevant sanitized logs, stack traces, or configuration.
-   Whether you believe the issue is already public or actively exploited.
-   Your preferred credit name, or a request to remain anonymous.

## What to expect

-   We aim to acknowledge a report within **7 days** and provide an initial
assessment within **14 days**.
-   Valid reports are fixed on `main` and, where practical, in a patched
    release. Timelines depend on severity and complexity.
-   We coordinate disclosure with the reporter. Please allow up to **90 days**
    before public disclosure, or longer by agreement, so deployments can
    update. We will credit reporters who want credit.
-   Please do not publicly disclose an exploitable issue before a fix or
    mitigation is available and coordinated.

This is a best-effort open-source process, not a paid bug bounty. There is no
guaranteed reward.

## Scope

In scope: Relay source, the Go SDK, container images built from this
repository, and the documented deployment configurations.

Out of scope: vulnerabilities in third-party dependencies that have not been
shown to affect Relay (report them upstream), operator misconfiguration that
contradicts documented requirements, and social engineering.

## Credential and secret handling

-   Never include real API keys, passwords, bootstrap tokens, TLS private
    keys, or production database dumps in a report, log, or proof of concept.
-   Redact secrets and personal data; use disposable test credentials.
-   If a credential may have been exposed, rotate it immediately
    (API keys via the API rotation endpoint; database, Redis, and bootstrap
    credentials through the deployment's secret mechanism) and mention the
    exposure without quoting the secret.
-   Reports and advisories are handled privately until coordinated
    disclosure.
