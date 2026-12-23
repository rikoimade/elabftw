# IMRE eLabFTW Fork — Team Development Guidelines

This document defines the engineering rules for internal IMRE development on this eLabFTW fork. Every proposed feature or pull request must follow these guidelines so the fork stays **lean, secure, and cleanly rebaseable onto official upstream `elabftw/elabftw`**.

---

## 1. Branching Strategy

| Branch | Purpose | Rules |
|---|---|---|
| `master` | Clean mirror of upstream `elabftw/elabftw` | **Never commit custom code here.** Fast-forward only from upstream. |
| `main` | Internal IMRE development & release branch | All IMRE features merge here via PR; periodically rebased/merged from `master`. |
| `feat/<name>`, `fix/<name>` | Short-lived developer branches | Branch from `main`, keep PRs focused and small. |

- Keep the diff against `master` as small and modular as possible.
- Never force-push `master`.

---

## 2. Database Schema Compatibility (Mandatory Rule)

**Every proposed feature MUST remain compatible with the upstream eLabFTW database schema.**
This ensures seamless upstream upgrades, intact `.eln` exports, and safe rollback at any time.

### Hierarchy of Preference
1. **Zero schema change (strongly preferred):**
   Use existing upstream structures first — `metadata` (`extra_fields` JSON), `tags`, `experiments_templates`, `items_types` (resource templates), entity links (`experiments2items`, `items2items`), and `uploads`. Most materials-science workflows (recipes, characterization metadata, sample templates, calculators, viewers) need **zero** SQL changes.
2. **Additive-only schema change (requires maintainer approval):**
   Allowed **only** if existing upstream structures genuinely cannot represent the feature (e.g., hierarchical `folders` or `teams.description`). Must obey **all** of the following:
   - **Never** alter, rename, drop, or change the type/nullability/default of any upstream column or index.
   - **Never** add a `NOT NULL` column without a safe default to an upstream table.
   - New columns on upstream tables must be **nullable (`NULL DEFAULT NULL`)** and any foreign keys referencing new custom tables must use `ON DELETE SET NULL` (deleting custom metadata must never delete lab records).
   - New custom domain data should live in **dedicated tables** with clear prefixes/names that cannot collide with upstream tables.
   - **Migration format:**
     1. Generate via `docker exec elabftw bin/console dev:genschema <short_name>` (UUIDv7 migration).
     2. **Never** add numbered `schemaNNN.sql` files and **never** bump `SchemaVersionChecker::REQUIRED_SCHEMA`.
     3. Write both an **idempotent up migration** (safe with `db:update --force`) and a **complete `.down.sql` rollback** (using `DropFK`, `DropIdx`, `DropColumn` helpers from `src/sql/procedures.sql`).
     4. Update `src/sql/structure.sql` so fresh installs match migrated databases.
     5. Run `docker exec elabftw composer dump-autoload` to regenerate `BuildInfo::MIGRATIONS`.
     6. Verify full round-trip before opening a PR:
        ```bash
        docker exec elabftw bin/console db:update
        docker exec elabftw bin/console db:status
        docker exec elabftw bin/console db:revert <uuid>
        docker exec elabftw bin/console db:update
        ```

---

## 3. Keeping the Repository Lean

- **Additive files over editing upstream files:** put new logic in dedicated files (`src/Models/*.php`, `src/Services/*.php`, `src/ts/components/*.svelte`, `src/scss/_*.scss`) and keep edits to upstream core files minimal and surgical.
- **No large binaries or raw SQL dumps in git:**
  - Do **not** commit database dumps, screenshots, instrument raw data files, or compiled bundles.
  - Define materials-science demo/dummy datasets as lightweight YAML files (modeled on `src/tools/populate-config.yml.dist`) loaded via `docker exec elabftw bin/console db:populate <path-to-yaml>`.
- **No secrets or local artifacts in git:** never commit `.env`, API keys, private keys, or temporary files. Keep local scratch notes/logs inside `.scratch/` (already gitignored and dockerignored).
- **Minimal dependencies:** avoid adding new Composer or npm packages unless strictly needed; every new package must pass `composer audit` / `yarn npm audit` with zero high/critical CVEs and Yarn's `npmMinimalAgeGate`.

---

## 4. Coding & Security Standards

- **Run everything inside Docker:** run all PHP, Composer, Yarn, PHPUnit, and `bin/console` commands via `docker exec elabftw ...` — never on the host.
- **Backend (PHP 8.4):**
  - `declare(strict_types=1);` in every PHP file; follow PSR / `.php-cs-fixer.dist.php`.
  - Validate all request inputs with `Elabftw\Params\Guard`; never read `$_GET` / `$_POST` / `$_COOKIE` directly.
  - Enforce permissions on every query/endpoint (`CanSqlBuilder`, `isSysadminOrExplode()`, `TeamsHelper::isActiveUserInTeam()`).
  - Throw typed exceptions from `Elabftw\Exceptions\*` (`ImproperActionException`, `ForbiddenException`); never generic `Exception`.
  - Use parameterized PDO queries (`prepare` / `bindValue`) only — never interpolate variables into SQL.
  - Document new API endpoints in `apidoc/v2/` and verify with `yarn apidocv2:bundle`.
- **Frontend (TypeScript & Svelte 5):**
  - Vanilla TypeScript and Svelte 5 only — no new jQuery.
  - Never use raw `.innerHTML` or unsanitized `{@html ...}` (always sanitize with `DOMPurify.sanitize()` or use Svelte text interpolation).
  - Make all user-facing strings translatable (`|trans` in Twig, `i18next.t()` in TS, regenerated via `docker exec elabftw bin/console dev:i18n4js`).
  - Use CSS custom properties (`var(--primary)`, `var(--white)`, `var(--medium)`, etc.) so light, dark, and midnight themes work automatically.

---

## 5. Local Development & Verification Checklist

### Dev Environment Quick Start
- Start stack: `./containers/elabdev/start.sh` → `https://elab.localhost:3148`
- Seeded dev Sysadmin accounts (from `src/tools/populate-config.yml.dist`):
  - `toto@yopmail.com` / `totototototo`
  - `demo@elabftw.net` / `testPassword`
- Sysadmin Security Audit UI: `https://elab.localhost:3148/sysconfig.php` → **Security Audit** tab.

### Required Checks Before Opening a PR
```bash
# 1. PHP & Frontend unit tests (write PHPUnit tests using TestsUtilsTrait for every new model/service)
docker exec elabftw php vendor/bin/phpunit tests/unit/models/<YourTest>.php

# 2. Formatting, static analysis, CSS/JS/Twig lint
docker exec elabftw ./vendor/bin/php-cs-fixer fix --config=.php-cs-fixer.dist.php --dry-run -v <changed-php-files>
docker exec elabftw yarn static
docker exec elabftw yarn csslint
docker exec elabftw yarn jslint
docker exec elabftw yarn twigcs

# 3. Built-in security checks (static sinks, secret scan, Psalm taint analysis, posture audit)
docker exec elabftw yarn security:static
docker exec elabftw yarn security:taint
docker exec elabftw bin/console security:audit --offline

# 4. Frontend bundle & OpenAPI verification
docker exec elabftw yarn apidocv2:bundle
docker exec elabftw yarn buildall:dev
```
