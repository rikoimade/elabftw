# Custom eLabFTW Fork — Implementation Plan

## Vision & Fork Strategy

This fork customizes official **eLabFTW** to improve day-to-day usability around three core features:

1. **Left-side Team Switcher Pane** — fast, one-click team switching in card or tree view directly inside the workspace sidebar.
2. **Hierarchical Folder & Directory View** — organize and browse Experiments and Resources (`items`) in nested folders, alongside optional virtual groupings.
3. **Interactive Relation Graph View** — visualize relationships between Experiments and Resources globally and around any individual entry.

### Upstream-Friendly Fork Principles

To make future merges/rebases from official `elabftw/elabftw` as painless as possible:

- **Additive over invasive**: keep new domain logic in dedicated files (`src/Models/Folders.php`, `src/Models/Graph.php`, `src/Controllers/GraphController.php`, `src/ts/components/*.svelte`, `src/scss/_custom-*.scss`) and keep edits to upstream core files minimal and surgical.
- **Follow eLabFTW conventions strictly**:
  - PHP 8.x `declare(strict_types=1);`, `Elabftw\Params\Guard`, `Elabftw\Exceptions\*`, `RestInterface` models.
  - Database changes via UUIDv7 migrations (`bin/console dev:genschema`) + `src/sql/structure.sql` + `composer dump-autoload` (never `schemaNNN.sql` or `REQUIRED_SCHEMA`).
  - Frontend in TypeScript + Svelte 5 components (matching existing `EntityList.svelte` / `SearchBar.svelte`), lazy-loaded via `src/ts/page-loader.ts`, no new jQuery.
  - All user-facing strings translatable (`|trans` in Twig, `i18next.t()` in TS, regenerated via `bin/console dev:i18n4js`).
  - Any new `web/*.php` entry file requires a container restart so nginx updates `%PHP_FILES_NGINX_ALLOWLIST%`.
  - All PHP/Composer/Yarn/`bin/console` commands run inside `docker exec elabftw ...`.

---

## Feature 1: Left-Side Team Switcher Pane (Card & Tree Views)

### Current Limitation
Switching teams currently requires opening the top-right user menu (`src/templates/head.html`) → `login.php?switch_team=1`, which clears `is_auth`, deletes the `token_team` cookie, and redirects through the login team-selection screen (`web/login.php` + `LoginController`).

### Target Experience
A persistent **Team Switcher section** inside the left workspace sidebar (`#workspace-sidebar`, `src/templates/sidebar.html`) so users belonging to multiple teams can see their active team at a glance and switch in one click:

- **Card view**: compact team cards showing team initials/color avatar, team name, active indicator, and user role badge (`Owner` / `Admin` / `Member`), plus a quick search input when the user belongs to many teams.
- **Tree view**: hierarchical grouping of teams (e.g. grouped by organization `teams.orgid` or `Pinned / All teams`), with optional expandable quick links under each team (`Experiments`, `Resources`, `Graph`) to jump directly into that team + section.
- **Compact sidebar support**: when `#workspace-sidebar` is collapsed to `64px`, show the active team avatar button and open the switcher as a flyout using the existing sidebar flyout pattern in `src/ts/sidebar-navigation.ts`.
- **View toggle & persistence**: switch between Card and Tree mode via a toggle button; persist mode, pinned teams, and expanded org groups in `localStorage` keyed by `userId`.

### Technical Design

#### Backend
1. **Enrich selectable teams payload**:
   - Extend or wrap `Elabftw\Auth\SelectableTeamsProvider` / `UsersHelper::getSelectableTeams()` to also include `orgid` (already a column on `teams`) and team visibility/role flags.
   - Expose the user's selectable teams to templates (via `App` or `App->Users->userData`) and/or a lightweight `GET` endpoint so the sidebar renders immediately without extra loading flicker.
2. **Instant team-switch endpoint**:
   - Add a dedicated CSRF-protected endpoint (recommended: `web/app/controllers/SwitchTeamController.php` + `src/Controllers/SwitchTeamController.php`, or `PATCH /api/v2/users/me` with a new `Action::SwitchTeam`).
   - Validation & security:
     - Reject anonymous users (`App->isAnonymous()`) and impersonated sessions (`$App->Users->impersonatorId !== null`) with `ForbiddenException`.
     - Validate `team_id` via `Guard::getNonZeroPositiveIntValueOfRequiredParam()`.
     - Verify active membership using `TeamsHelper::isActiveUserInTeam($userid)`.
     - Update `$Session->set('team', $targetTeamId)` and refresh the `token_team` cookie if a remember-me `token` cookie is present.
     - Optionally record a team-switch audit event in `src/AuditEvent/`.
   - Return JSON `{ team_id, redirect_url }` so the frontend navigates cleanly (staying on `experiments.php` / `database.php` / `graph.php` without stale `?id=` params from the previous team, or falling back to `dashboard.php`).

#### Frontend
- New Svelte 5 component: `src/ts/components/TeamSwitcherPane.svelte`, mounted from `src/ts/sidebar-navigation.ts` (or a dedicated lazy/bootstrapped helper) into a container in `src/templates/sidebar.html`.
- Styling in `src/scss/_team-switcher.scss` imported from `src/scss/main.scss`, using CSS custom properties so light/dark themes and user `--primary` color work automatically.

#### Tests
- PHPUnit test for `SwitchTeamController` / team-switch action:
  - Authorized member switches team → session `team` updated.
  - Non-member / archived member / anonymous / impersonated user → `ForbiddenException` (403).
  - Invalid/missing `team_id` → `ImproperActionException` (400).

---

## Feature 2: Hierarchical Folder & Directory View for Experiments & Resources

### Current Limitation
Experiments (`experiments`) and Resources (`items`) are stored and shown in flat lists (`EntityList.svelte` for `DisplayMode::Normal` `'it'`, AG Grid for `DisplayMode::Table` `'tb'`). Existing `category`, `status`, and `tags` are flat metadata and do not provide nested directory organization.

### Design Choice: Real Folders + Optional Virtual Grouping
We recommend a **real, database-backed folder hierarchy** (like `storage_units`, which already uses `parent_id` + recursive CTEs in `src/Models/StorageUnits.php`), paired with **virtual folder grouping** (by Category, Status, Owner, or Date) for users who haven't filed older entries yet.

Why a dedicated `folders` table instead of overloading `categories` or `tags`?
- Categories are tightly coupled to team templates and status workflows in eLabFTW.
- Tags are many-to-many and don't naturally map to a single directory path.
- A dedicated `folders` table with nullable `folder_id` on `experiments` and `items` is 100% backwards-compatible with existing data, ELN exports, and upstream queries (`folder_id IS NULL` = "Unfiled / Root").

### Technical Design

#### Database Schema (UUIDv7 migration + `src/sql/structure.sql`)
1. New table `folders`:
   ```sql
   CREATE TABLE `folders` (
     `id` INT UNSIGNED NOT NULL AUTO_INCREMENT,
     `team` INT UNSIGNED NOT NULL,
     `entity_type` ENUM('experiments', 'items') NOT NULL,
     `parent_id` INT UNSIGNED NULL DEFAULT NULL,
     `name` VARCHAR(255) NOT NULL,
     `color` VARCHAR(6) NULL DEFAULT NULL,
     `icon` VARCHAR(64) NULL DEFAULT NULL,
     `position` INT UNSIGNED NOT NULL DEFAULT 0,
     `userid` INT UNSIGNED NOT NULL,
     `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
     `modified_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
     PRIMARY KEY (`id`),
     INDEX `idx_folders_team_type_parent` (`team`, `entity_type`, `parent_id`),
     CONSTRAINT `fk_folders_parent` FOREIGN KEY (`parent_id`) REFERENCES `folders` (`id`) ON DELETE CASCADE,
     CONSTRAINT `fk_folders_team` FOREIGN KEY (`team`) REFERENCES `teams` (`id`) ON DELETE CASCADE
   ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE utf8mb4_0900_ai_ci;
   ```
2. Nullable folder reference on concrete entities:
   - `ALTER TABLE experiments ADD COLUMN folder_id INT UNSIGNED NULL DEFAULT NULL, ADD INDEX idx_experiments_folder (folder_id), ADD CONSTRAINT fk_experiments_folder FOREIGN KEY (folder_id) REFERENCES folders (id) ON DELETE SET NULL;`
   - `ALTER TABLE items ADD COLUMN folder_id INT UNSIGNED NULL DEFAULT NULL, ADD INDEX idx_items_folder (folder_id), ADD CONSTRAINT fk_items_folder FOREIGN KEY (folder_id) REFERENCES folders (id) ON DELETE SET NULL;`
   - Using `ON DELETE SET NULL` guarantees deleting a folder **never deletes lab records** — entries safely become unfiled at root (or optionally move to parent folder in model logic).
   - Provide full idempotent `.down.sql` using `DropFK`, `DropIdx`, `DropColumn` from `src/sql/procedures.sql`.

#### Backend & API
1. **New model `Elabftw\Models\Folders`** (extends `AbstractRest`, implements `RestInterface`):
   - Exposed at `/api/v2/folders` (`ApiEndpoint::Folders`, wired in `Apiv2Controller::getModel()`).
   - Operations:
     - `GET /api/v2/folders?entity_type=experiments|items`: returns the current team's folder tree (with computed `full_path` via recursive CTE, modeled after `StorageUnits::readPaths()`, plus per-folder visible entity counts respecting read permissions).
     - `POST /api/v2/folders`: create folder (`name`, `entity_type`, optional `parent_id`, `color`, `icon`). Enforce team write permissions and max nesting depth (e.g. 16).
     - `PATCH /api/v2/folders/{id}`: rename, recolor, reorder, or move (`parent_id`), with **cycle detection** (cannot move a folder into itself or any of its descendants).
     - `DELETE /api/v2/folders/{id}`: delete folder (optionally reparenting child folders/entities to `$parent_id` or unfiling them, depending on `recursive` flag).
2. **Entity integration**:
   - Add `folder_id` to `Experiments` / `Items` (`AbstractConcreteEntity`) readable fields and patchable fields (`PATCH /api/v2/experiments/{id}` with `{ folder_id: 12 | null }`).
   - Add `folder` and `include_subfolders` query parameters to `EntitySqlBuilder` and entity query params (`folder=unfiled` for `folder_id IS NULL`, `folder=<id>` for exact match or recursive CTE subtree when `include_subfolders=1`).
   - Support setting `folder_id` on entity creation (`POST /api/v2/experiments` / `items`) so "New Experiment in this folder" works seamlessly.
   - Support batch move (`Action::Update` / `folder_id`) in `Models/Batch.php` for multi-selected entries.
3. **Display Mode**:
   - Add `case Tree = 'tr';` to `src/Enums/DisplayMode.php` (alongside `'it'` and `'tb'`).
4. **OpenAPI v2 Spec**:
   - Add `apidoc/v2/paths/folders.yaml`, `apidoc/v2/paths/folders-id.yaml`, and component schemas; verify with `yarn apidocv2:bundle`.

#### Frontend
1. **3-way Layout Switcher in `src/templates/show.html` & `src/ts/show.ts`**:
   - Replace the 2-way List/Table toggle with a 3-way segmented control: **List (`it`) | Table (`tb`) | Folder Explorer (`tr`)**.
2. **Explorer Component (`src/ts/components/EntityExplorer.svelte`)**:
   - **Left Directory Pane** (resizable):
     - Special root items: `All`, `Unfiled`, plus a toggle for **Virtual Grouping** (`Folders` / `By Category` / `By Status` / `By Date`).
     - Collapsible nested folder tree with counts, folder icons/colors, context menu (`New subfolder`, `Rename`, `Color`, `Delete`), and inline quick-filter.
     - Native HTML5 drag-and-drop: drag an experiment/resource onto a folder to move it (`PATCH`), drag a folder onto another folder to reparent it.
   - **Right Content Pane**:
     - Directory breadcrumb bar (`Experiments / Project A / Phase 2`) + `Include subfolders` toggle + `+ New folder` + `+ New entry here`.
     - Subfolder cards grid at top (optional collapsible strip) followed by the existing `EntityList.svelte` (or table) synced to the URL query params (`?folder=...`), so all existing search bar, tag, category, status, owner, and scope filters continue to work together.
3. **Entity Edit/View page integration**:
   - Show the entity's folder path breadcrumb on `view` mode and a folder picker dropdown on `edit` mode.

#### Tests
- PHPUnit tests for `Folders`: CRUD, team isolation, cycle-prevention on move, recursive subtree query, `ON DELETE SET NULL` safety, `EntitySqlBuilder` filtering by `folder` and `include_subfolders`.

---

## Feature 3: Interactive Relation Graph View (Experiments ↔ Resources)

### Current Limitation
eLabFTW already stores rich entity relationships in four link tables (`experiments2experiments`, `experiments2items`, `items2experiments`, `items2items`) plus provenance (`created_from_id` / `created_from_type`), compounds (`compounds2*`), and storage containers (`containers2*`). However, users can only see links one entity at a time as a flat list on the entity view page.

### Target Experience
Two complementary views powered by the same backend API and graph component:

1. **Global Relation Graph Page (`web/graph.php`)** — accessible from the left sidebar (`Graph view`):
   - Interactive canvas displaying Experiments and Resources as nodes and their links as directional edges.
   - Filter bar: Scope (My / Team / All), Entity types (Experiments / Resources / optional Compounds), Folder, Category, Status, Tag, search-and-focus node, toggle orphan (unlinked) nodes.
   - Layout modes: **Force-directed (cose/fCoSE)**, **Hierarchical / DAG (breadthfirst)**, **Concentric (by degree)**, and **Clustered by Folder** (using compound parent nodes when folders exist!).
   - Click any node to open a right-side **Inspector Drawer**: title, type, category, status, owner, date, folder path, tags, incoming/outgoing links, "Open entry", and "Focus local neighborhood (1–2 hops)".
   - Export current view as **PNG** or **SVG**.
2. **Local Graph Panel on Entity View Pages (`experiments.php?mode=view&id=...`, `database.php?mode=view&id=...`)**:
   - Collapsible section or modal ("View relation graph") showing the 1-hop or 2-hop neighborhood centered on the current experiment/resource, with a button to "Open in full Graph View".

### Technical Design

#### Graph Library Recommendation
**Cytoscape.js** (`cytoscape` + `cytoscape-fcose` or built-in `cose`/`breadthfirst`/`concentric`):
- Purpose-built for scientific/biological network graphs (very natural fit for an ELN).
- Native support for **compound nodes** (perfect for grouping nodes by Folder or Category!).
- Canvas-based rendering handles 500–2,000+ nodes smoothly, with built-in zoom/pan, neighborhood highlighting, and PNG export.
- Pure TypeScript API, zero React dependency, and lazy-loaded into its own webpack chunk via `src/ts/page-loader.ts` so other pages pay zero bundle cost.

*(Alternative if ultra-minimal bundle size is preferred: `d3-force` + custom HTML5 Canvas renderer.)*

#### Backend & API
1. **New model `Elabftw\Models\Graph`** (read-only `RestInterface`, exposed at `GET /api/v2/graph` via `ApiEndpoint::Graph`):
   - Supported query params:
     - `scope` (`1` mine, `2` team, `3` all; default team)
     - `types` (`experiments,items`, default both)
     - `center_type` (`experiments` | `items`), `center_id` (int), `depth` (`1`–`3`, default `1`) for local neighborhood traversal
     - `folder` (int), `include_subfolders` (`0`/`1`), `category`, `status`, `tag`, `q`
     - `include_orphans` (`0`/`1`, default `0` for global view to reduce noise)
     - `include_provenance` (`0`/`1`, optional dashed edges for `created_from_id`)
     - `limit` (default `300`, hard cap `1500` to keep queries fast)
   - **Strict Permission Enforcement**:
     - Fetch readable `experiments` and `items` using eLabFTW's existing `CanSqlBuilder` / permission clauses (`state = Normal` by default).
     - Query edges from `experiments2experiments`, `experiments2items`, `items2experiments`, `items2items` **only where BOTH `item_id` and `link_id` are in the user's permitted node set**. Never leak private entity IDs or titles through edges.
   - **Response JSON shape**:
     ```json
     {
       "nodes": [
         {
           "uid": "experiments:42",
           "id": 42,
           "type": "experiments",
           "title": "PCR Amplification #4",
           "custom_id": "EXP-042",
           "category_title": "Molecular Biology",
           "category_color": "2980b9",
           "status_title": "Running",
           "status_color": "27ae60",
           "folder_id": 7,
           "date": "2026-12-15",
           "owner": "Jane Doe",
           "url": "experiments.php?mode=view&id=42"
         }
       ],
       "edges": [
         {
           "id": "e2i:42:18",
           "source": "experiments:42",
           "target": "items:18",
           "relation": "experiments2items"
         }
       ],
       "folders": [
         { "id": 7, "parent_id": null, "name": "Project A", "color": "3498db" }
       ],
       "meta": {
         "node_count": 124,
         "edge_count": 203,
         "truncated": false
       }
     }
     ```
2. **Entry page & Controller**:
   - `web/graph.php` → `src/Controllers/GraphController.php` (extending `AbstractHtmlController`) → `src/templates/graph.html`.
   - Add navigation link in `src/templates/navigation-links.html`.
   - Remember to restart the `elabftw` container after creating `web/graph.php` so nginx regenerates `%PHP_FILES_NGINX_ALLOWLIST%`.

#### Frontend
- New entry chunk in `src/ts/page-loader.ts` when `window.location.pathname === '/graph.php'` or `#entity-local-graph` is present.
- Svelte 5 components:
  - `src/ts/components/RelationGraph.svelte` (reusable canvas wrapper around Cytoscape.js, theme-aware via `getComputedStyle(document.documentElement)` CSS variables).
  - `src/ts/components/GraphInspector.svelte` (node details & quick actions).
  - `src/ts/graph.ts` (bootstrapper for both global page and local entity view modal/drawer).
- Styles in `src/scss/_graph.scss` imported in `src/scss/main.scss`.

#### Tests
- PHPUnit tests for `Graph`:
  - Returns `experiments2experiments`, `experiments2items`, `items2experiments`, `items2items` edges accurately.
  - Strictly excludes unreadable nodes and any edges touching unreadable nodes (using `TestsUtilsTrait` with two users in different teams / `UserOnly` visibility).
  - Local neighborhood traversal respects `depth` (1 vs 2 hops).
  - `include_orphans=0` vs `1` behaves correctly.

---

## Local macOS Development Setup (Colima)

For institutional/open-source licensing compatibility on macOS, this fork uses **Colima** + Homebrew `docker` / `docker-compose` / `docker-buildx` (production Linux servers use standard Docker Engine CE directly).

### First-Time Machine Setup
```bash
# 1. Install Colima and Docker CLI + plugins
brew install colima docker docker-compose docker-buildx

# 2. Register Homebrew CLI plugins for Docker
mkdir -p ~/.docker
cat > ~/.docker/config.json <<'EOF'
{
  "cliPluginsExtraDirs": [
    "/opt/homebrew/lib/docker/cli-plugins"
  ]
}
EOF

# 3. Start Colima with Apple Virtualization + virtiofs (fast bind mounts)
colima start --vm-type vz --mount-type virtiofs --cpu 6 --memory 8 --disk 60

# 4. Initialize eLabFTW dev stack (first time only)
ELABIMG_BASE=elabftw/elabimg:edge ./containers/elabdev/init.sh
```

> **Notes:**
> - After reboot, run `colima start` (or `brew services start colima`) and `./containers/elabdev/start.sh`.
> - `init.sh` generates a self-signed certificate for `https://elab.localhost:3148` when `mkcert` is not installed. (Optional: install `mkcert` and run `mkcert -install` interactively if you want browser-trusted local certs.)
> - Whenever a new PHP entry file is added under `web/`, restart the `elabftw` container (`docker restart elabftw`) so nginx regenerates `%PHP_FILES_NGINX_ALLOWLIST%`.
> - Dev login after `db:populate`: `toto@yopmail.com` / `totototototo` at `https://elab.localhost:3148`.

---

## Phased Delivery Roadmap

### Phase 0 — Environment & Baseline Setup
- [x] Install Colima + Docker CLI/Compose/Buildx and verify dev containers (`elabftw` & `mysql`).
- [x] Work on custom branch (`custom`) separated from `master`.
- [x] Verify baseline build (`docker exec elabftw yarn buildall:dev`), i18n generation (`bin/console dev:i18n4js`), static analysis (`psalm`, `phpstan`), linters (`phpcs`, `csslint`, `jslint`, `twigcs`), and PHPUnit.

### Phase 1 — Left-Side Team Switcher Pane (No DB Migration, Fast Win)
- [x] Add `SwitchTeamController` (`src/Controllers/SwitchTeamController.php` + `web/app/controllers/SwitchTeamController.php`) with CSRF, membership (`TeamsHelper::isActiveUserInTeam`), impersonation/anonymous guards, `token_team` cookie refresh, and redirect sanitization; enrich `Users::readOneFull()` with `t.orgid`.
- [x] Build `TeamSwitcherPane.svelte` (Card view + Tree view + live filter + pinning + quick team jump links + `localStorage` persistence).
- [x] Wire into `src/templates/sidebar.html`, `src/ts/sidebar-navigation.ts`, `src/ts/page-loader.ts`, `src/ts/team-switcher.ts`, and `src/scss/_team-switcher.scss`.
- [x] Add PHPUnit tests (`tests/unit/controllers/SwitchTeamControllerTest.php` — 18 tests passing) and verify linters/static analysis.
- [x] Live end-to-end verification (HTTPS login, `sidebar-teams-mount` payload with `orgid`, instant team switch `1 → 2`, unauthorized team 403 rejection, missing-CSRF `X-Elab-Need-Auth` handling, compiled webpack chunk).

### Phase 2 — Hierarchical Folder & Directory View & Team Hub Dashboard
- [x] Generate UUIDv7 DB migration (`migration-01a292a5-dee6-794f-b8a9-6e71448e7470_add-folders.sql` / `.down.sql`), update `src/sql/structure.sql`, run `composer dump-autoload`, and verify `db:update` → `db:revert` → `db:update`.
- [x] Implement `Elabftw\Models\Folders`, `ApiEndpoint::Folders`, `Apiv2Controller` wiring, and OpenAPI v2 spec (`yarn apidocv2:bundle` passing).
- [x] Integrate `folder_id` into `AbstractEntity`, `EntitySqlBuilder`, `DisplayParams`, `EntityParams`, `AbstractEntityController`, and `DisplayMode::Tree`.
- [x] Integrate folder hierarchy directly into `#workspace-sidebar` (`SidebarFolderTree.svelte` under Experiments & Resources) with drag-and-drop move/reparenting, inline create/rename/delete, and a slim contextual `FolderBar.svelte` above the clean List | Table main area + bulk "Move to folder" + Table `Folders` column.
- [x] Streamline `TeamSwitcherPane.svelte` tree view to pure Organization → Team switching (removing redundant Dashboard/Experiments/Resources quick leaves).
- [x] Upgrade `dashboard.php` into a **Team Hub** with `teams.description` (`migration-01a292f6-59d2-7d9b-ab88-f7ecba2c9347_add-team-description.sql`), Team Announcement card, inline admin overview editor (`dashboard.ts` + `admin.html`), Team Statistics cards (`Teams::getStats()`), and Status Breakdown bars (`Teams::getStatusBreakdown()`).
- [x] Add folder breadcrumb on entity `view.html` and auto-saving folder selector on `edit.html`.
- [x] Add PHPUnit tests (`tests/unit/models/FoldersTest.php` — 6 tests / 31 assertions passing), verify `psalm`, `phpstan`, `php-cs-fixer`, `csslint`, `jslint`, `twigcs`, and live browser flows on `dashboard.php`, `experiments.php`, and `database.php`.

### Phase 3 — Interactive Relation Graph View
- [x] Implement `Elabftw\Models\Graph`, `ApiEndpoint::Graph`, `GraphController`, `web/graph.php`, `src/templates/graph.html`, OpenAPI v2 spec (`apidoc/v2/paths/graph.yaml`, `components/schemas/graph.yaml`), and sidebar link (`Relation graph`); restarted `elabftw` container for nginx allowlist.
- [x] Install `cytoscape` + `@types/cytoscape` via `docker exec elabftw yarn add -D cytoscape @types/cytoscape`.
- [x] Build `RelationGraph.svelte` + `GraphInspector.svelte` + `src/ts/graph.ts` (lazy-loaded webpack chunk) + `src/scss/_graph.scss` with interactive node-and-wire canvas (`Select | Connect wire` mode with live SVG Bezier wire dragging for 1-to-1 / 1-to-many / many-to-1 / many-to-many connections, `One-way` / `Two-way` toggle, Batch wire composer, `+ Add entry` canvas node picker, edge disconnect bar & `Delete` key, force/hierarchical/concentric/circle/grid layouts, search-and-focus, zoom/fit, PNG export, provenance edges toggle, and compound **Group by folder** mode).
- [x] Add lazy collapsible **View relation graph** 1–3 hop local panel on entity `view.html` pages (`experiments.php?mode=view`, `database.php?mode=view`) and **View in graph** shortcut in `FolderBar.svelte`.
- [x] Add PHPUnit permission & traversal tests (`tests/unit/models/GraphTest.php`) and verify live in browser on `graph.php` and `experiments.php?mode=view`.

### Phase 4 — Cross-Feature Polish & Verification
- [x] Connect Folder Hierarchy + Graph View: "Group by folder" compound-node mode and "View in graph" folder shortcut.
- [x] Regenerate JS i18n strings (`docker exec elabftw bin/console dev:i18n4js`).
- [x] Run validation suite inside container (`psalm`, `phpstan`, `php-cs-fixer` on changed files, `jslint`, `csslint`, `twigcs`, `apidocv2:bundle`, `yarn build:dev`, and PHPUnit suites: `SwitchTeamControllerTest`, `FoldersTest`, `GraphTest` — 27/27 tests passing).

---

## Decisions to Confirm Before Implementation

Before starting Phase 1, please confirm your preferences on these four choices:

1. **Team Switcher placement**:
   - **(A)** Collapsible section at the top of the existing `#workspace-sidebar` (cleanest integration with existing resize/compact/mobile drawer).
   - **(B)** Dedicated slim icon/card rail on the far left beside `#workspace-sidebar` (Slack/Discord style).
2. **Folder hierarchy scope**:
   - **(A)** Team-scoped folders (`experiments` folders separate from `items` folders, visible to team members; entries keep their own eLabFTW read/write permissions). *(Recommended)*
   - **(B)** Shared folders that can hold both Experiments and Resources together in one unified tree.
   - **(C)** Personal-only folders per user.
3. **Graph engine**:
   - **(A)** `cytoscape` (feature-rich, compound folder grouping, built-in layouts & PNG export). *(Recommended)*
   - **(B)** `d3-force` + lightweight custom Canvas renderer (smaller bundle, more custom code).
4. **Graph extras**:
   - Should the first version include only `Experiments` + `Resources` links, or also `Compounds` and `Template/Duplicate provenance` (`created_from_id`) edges?
