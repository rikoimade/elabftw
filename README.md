# eLabFTW — Custom Research Lab Fork

A customized, upstream-compatible fork of [eLabFTW](https://github.com/elabftw/elabftw) (open-source Electronic Lab Notebook) tailored for research lab workflows, local AI assistance, and self-hosted security auditing.

- **Current version:** see [`VERSION`](./VERSION) (`<upstream>-custom.<revision>`)
- **License:** GNU AGPL-3.0 ([`LICENSE`](./LICENSE))

---

## Custom Features

On top of upstream eLabFTW, this fork adds:

1. **Team Hub & Sidebar Team Switcher** — Redesigned Dashboard Team Hub (`dashboard.php`) and instant one-click team switching in the left sidebar (`Card` and `Tree` views) with team descriptions.
2. **Hierarchical Folders** — Nested folder organization for Experiments and Resources (`items`) in the left sidebar, including single/multi-row drag-and-drop in Table mode.
3. **Interactive Relation Graph Canvas** — Cytoscape-based node-and-wire canvas (`graph.php`) for visualizing and editing relationships (1:1, 1:N, N:1, N:M) across experiments and resources.
4. **Lab Assistant Chat** — Context-aware floating AI chat panel supporting LAN Ollama clusters (`one-north`, `two-north`, `three-north`), custom OpenAI-compatible/Ollama endpoints, offline fallback, and strict permission-filtered notebook tool calling. See [`docs/lab-assistant.md`](./docs/lab-assistant.md).
5. **Self Vulnerability & Security Scanner** — Built-in runtime posture and dependency CVE auditing via Sysconfig (**Security Audit** tab), `bin/console security:audit`, static/taint checks, and server-side container scanning.

All database extensions are strictly **additive and reversible** (UUIDv7 migrations) to maintain compatibility with upstream eLabFTW releases.

---

## Server Deployment (Docker Compose)

Full instructions live in [`containers/deploy-test/README.md`](./containers/deploy-test/README.md).

### First-time setup

```bash
git clone -b main <repo-url> elabftw
cd elabftw/containers/deploy-test
./setup.sh https://<SERVER-IP-OR-HOSTNAME>:3148
docker compose up -d
```

### Updating an existing deployment

```bash
cd /path/to/elabftw
git pull
cd containers/deploy-test
docker compose up -d --build
```

---

## Local Development

All PHP, Composer, Yarn, PHPUnit, and `bin/console` commands run **inside** the `elabftw` Docker container.

```bash
# Start local dev stack (https://elab.localhost:3148)
./containers/elabdev/start.sh

# Build frontend assets (JS + CSS + parser)
docker exec elabftw yarn buildall:dev

# Run custom unit tests
docker exec elabftw php vendor/bin/phpunit tests/unit/models/
```

Seeded dev Sysadmin credentials (from `src/tools/populate-config.yml.dist`):
- `toto@yopmail.com` / `totototototo`
- `demo@elabftw.net` / `testPassword`

---

## Self Security Scanning

```bash
# Runtime posture + Packagist/OSV.dev dependency CVE audit
docker exec elabftw bin/console security:audit

# Offline posture-only audit (air-gapped safe)
docker exec elabftw bin/console security:audit --offline

# Static sink/secret check + Psalm taint analysis
docker exec elabftw yarn security:static
docker exec elabftw yarn security:taint

# Full server pre/post-deploy scan (add --image elabftw-custom:local for Trivy OS scan)
./containers/deploy-test/scan.sh
```

Sysadmins can also run audits and download JSON reports directly in the browser under **Sysconfig → Security Audit**.

---

## Branching & Team Guidelines

- `master` — Clean mirror of upstream `elabftw/elabftw` (never commit custom code here).
- `main` — Internal IMRE development branch.

Before contributing or proposing a feature, read **[`IMRE_DEV_GUIDE.md`](./IMRE_DEV_GUIDE.md)** (especially the mandatory upstream database schema compatibility rules and pre-PR verification checklist).

---

## Upstream Credit, License & Security

This repository is a fork of **[elabftw/elabftw](https://github.com/elabftw/elabftw)**, originally created and maintained by **Nicolas CARPi**, **[Deltablot SASU](https://www.deltablot.com)**, and the [eLabFTW contributors](https://github.com/elabftw/elabftw/graphs/contributors).

- **Upstream repository:** [github.com/elabftw/elabftw](https://github.com/elabftw/elabftw)
- **Official website & docs:** [elabftw.net](https://www.elabftw.net) | [doc.elabftw.net](https://doc.elabftw.net)
- **License:** GNU AGPL-3.0-or-later (see [`LICENSE`](./LICENSE))
- **Trademark:** eLabFTW® is a registered trademark of Deltablot SASU. This fork is an independent customization and is not officially affiliated with or endorsed by Deltablot.
- **Security:** See [`SECURITY.md`](./SECURITY.md).
