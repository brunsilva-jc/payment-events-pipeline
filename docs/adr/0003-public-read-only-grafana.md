# ADR-0003: Public, read-only Grafana

**Status:** accepted · 2026-11-30

## Context
The point of the live deploy is that anyone (a recruiter, a reader of the articles) can open the
dashboard without an account. Grafana must stay safe to expose on the internet.

## Decision
- Anonymous access as **Viewer**; sign-up disabled; admin password from the environment.
- Dashboards and datasources are **provisioned from git** (read-only in the UI): the public cannot
  change them, and a lost volume loses nothing.
- Only Grafana is reachable from outside, through the machine's Caddy (TLS). Kafka, PostgreSQL,
  Prometheus and the consumers publish no host port.
- Prometheus caps the cost of any one query (`--query.timeout=20s`, `--query.max-samples=5e6`),
  because Viewers can run queries through the dashboard panels.
- Memory ceilings on every container (Grafana 256 MB, Prometheus 512 MB).

## Consequences
- An abusive visitor can at worst slow the dashboard or restart Prometheus (memory limit);
  neighbours on the VPS are not affected.
- Version and update checks are hidden/disabled to reduce fingerprinting.
