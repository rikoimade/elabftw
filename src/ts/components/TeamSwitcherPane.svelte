<script lang='ts'>
  /**
   * @author Nicolas CARPi / Deltablot
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import i18next from '../i18n';
  import { readStorage, writeStorage } from '../localStorage';
  import { notify } from '../notify';
  import type { SwitchableTeam } from '../team-switcher';

  type ViewMode = 'card' | 'tree';

  interface TeamGroup {
    key: string;
    label: string;
    isPinnedGroup: boolean;
    teams: SwitchableTeam[];
  }

  let {
    teams = [],
    currentTeamId,
    userId,
    canSwitch = true,
  } = $props<{
    teams: SwitchableTeam[];
    currentTeamId: number;
    userId: number;
    canSwitch?: boolean;
  }>();

  const t = (key: string, defaultValue: string): string => i18next.t(key, { defaultValue });

  const modeStorageKey = () => `team_switcher_mode_${userId}`;
  const pinsStorageKey = () => `team_switcher_pins_${userId}`;
  const expandedGroupsKey = () => `team_switcher_groups_${userId}`;
  const expandedTeamsKey = () => `team_switcher_expanded_${userId}`;

  function readJsonArray<T>(key: string, guard: (item: unknown) => item is T): T[] {
    try {
      const parsed: unknown = JSON.parse(readStorage(key) ?? '[]');
      return Array.isArray(parsed) ? parsed.filter(guard) : [];
    } catch {
      return [];
    }
  }

  const isNumber = (value: unknown): value is number => typeof value === 'number' && Number.isFinite(value);
  const isString = (value: unknown): value is string => typeof value === 'string';

  const savedMode = readStorage(modeStorageKey());
  let viewMode = $state<ViewMode>(savedMode === 'tree' ? 'tree' : 'card');
  let filterText = $state('');
  let switchingTeamId = $state<number | null>(null);
  let pinnedIds = $state<number[]>(readJsonArray(pinsStorageKey(), isNumber));
  let collapsedGroups = $state<string[]>(readJsonArray(expandedGroupsKey(), isString));
  let expandedTeamIds = $state<number[]>(readJsonArray(expandedTeamsKey(), isNumber));

  const QUICK_DESTINATIONS = [
    { path: '/dashboard.php', key: 'team-switcher-dashboard', fallback: 'Dashboard', icon: 'fa-gauge-high' },
    { path: '/experiments.php?scope=1', key: 'team-switcher-my-experiments', fallback: 'My experiments', icon: 'fa-user' },
    { path: '/experiments.php', key: 'team-switcher-experiments', fallback: 'Experiments', icon: 'fa-flask' },
    { path: '/database.php?scope=1', key: 'team-switcher-my-resources', fallback: 'My resources', icon: 'fa-user' },
    { path: '/database.php', key: 'team-switcher-resources', fallback: 'Resources', icon: 'fa-cubes-stacked' },
  ] as const;

  const filteredTeams = $derived.by(() => {
    const query = filterText.trim().toLocaleLowerCase();
    const list = query === ''
      ? [...teams]
      : teams.filter(team =>
        team.name.toLocaleLowerCase().includes(query)
        || (team.orgid ?? '').toLocaleLowerCase().includes(query),
      );

    // Keep current team prominent, then pinned teams, then alphabetical.
    return list.sort((a, b) => {
      const aPinned = pinnedIds.includes(a.id) ? 1 : 0;
      const bPinned = pinnedIds.includes(b.id) ? 1 : 0;
      if (aPinned !== bPinned) return bPinned - aPinned;
      return a.name.localeCompare(b.name);
    });
  });

  const treeGroups = $derived.by((): TeamGroup[] => {
    const pinned = filteredTeams.filter(team => pinnedIds.includes(team.id));
    const unpinned = filteredTeams.filter(team => !pinnedIds.includes(team.id));
    const hasOrgIds = unpinned.some(team => (team.orgid ?? '').trim() !== '');

    const groups: TeamGroup[] = [];
    if (pinned.length > 0) {
      groups.push({
        key: '__pinned__',
        label: t('team-switcher-pinned', 'Pinned teams'),
        isPinnedGroup: true,
        teams: pinned,
      });
    }

    if (!hasOrgIds) {
      if (unpinned.length > 0) {
        groups.push({
          key: '__all__',
          label: pinned.length > 0 ? t('team-switcher-other-teams', 'Other teams') : t('teams', 'Teams'),
          isPinnedGroup: false,
          teams: unpinned,
        });
      }
      return groups;
    }

    const byOrg = new Map<string, SwitchableTeam[]>();
    const noOrg: SwitchableTeam[] = [];
    for (const team of unpinned) {
      const org = (team.orgid ?? '').trim();
      if (org === '') {
        noOrg.push(team);
      } else {
        const bucket = byOrg.get(org) ?? [];
        bucket.push(team);
        byOrg.set(org, bucket);
      }
    }

    const sortedOrgs = [...byOrg.keys()].sort((a, b) => a.localeCompare(b));
    for (const org of sortedOrgs) {
      groups.push({
        key: `org:${org}`,
        label: org,
        isPinnedGroup: false,
        teams: byOrg.get(org) ?? [],
      });
    }

    if (noOrg.length > 0) {
      groups.push({
        key: '__other__',
        label: t('team-switcher-other-teams', 'Other teams'),
        isPinnedGroup: false,
        teams: noOrg,
      });
    }

    return groups;
  });

  function setViewMode(next: ViewMode): void {
    viewMode = next;
    writeStorage(modeStorageKey(), next);
  }

  function togglePin(teamId: number, event: MouseEvent): void {
    event.stopPropagation();
    pinnedIds = pinnedIds.includes(teamId)
      ? pinnedIds.filter(id => id !== teamId)
      : [...pinnedIds, teamId];
    writeStorage(pinsStorageKey(), JSON.stringify(pinnedIds));
  }

  function toggleGroup(groupKey: string): void {
    collapsedGroups = collapsedGroups.includes(groupKey)
      ? collapsedGroups.filter(key => key !== groupKey)
      : [...collapsedGroups, groupKey];
    writeStorage(expandedGroupsKey(), JSON.stringify(collapsedGroups));
  }

  function toggleTeamBranch(teamId: number, event: MouseEvent): void {
    event.stopPropagation();
    expandedTeamIds = expandedTeamIds.includes(teamId)
      ? expandedTeamIds.filter(id => id !== teamId)
      : [...expandedTeamIds, teamId];
    writeStorage(expandedTeamsKey(), JSON.stringify(expandedTeamIds));
  }

  function getTeamInitials(name: string): string {
    const parts = name.trim().split(/\s+/).filter(Boolean);
    if (parts.length === 0) return 'T';
    if (parts.length === 1) return parts[0].slice(0, 2).toUpperCase();
    return `${parts[0][0]}${parts[1][0]}`.toUpperCase();
  }

  function getTeamAccentIndex(teamId: number): number {
    return Math.abs(teamId) % 6;
  }

  function getRoleLabel(team: SwitchableTeam): string {
    if (team.is_owner === 1) return t('owner', 'Owner');
    if (team.is_admin === 1) return t('team-switcher-admin', 'Admin');
    return t('team-switcher-member', 'Member');
  }

  async function switchTeam(teamId: number, targetPath?: string): Promise<void> {
    if (!canSwitch || switchingTeamId !== null) {
      return;
    }

    if (teamId === currentTeamId) {
      if (targetPath && `${window.location.pathname}${window.location.search}` !== targetPath) {
        window.location.assign(targetPath);
      }
      return;
    }

    const csrfToken = document.querySelector('meta[name="csrf-token"]')?.getAttribute('content') ?? '';
    const redirect = targetPath ?? `${window.location.pathname}${window.location.search}`;
    switchingTeamId = teamId;

    try {
      const response = await fetch('/app/controllers/SwitchTeamController.php', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-CSRF-Token': csrfToken,
          'X-Requested-With': 'XMLHttpRequest',
        },
        body: JSON.stringify({
          team_id: teamId,
          redirect,
        }),
      });

      if (response.headers.get('X-Elab-Need-Auth') === '1') {
        window.location.assign('/login.php');
        return;
      }

      const payload = await response.json().catch(() => null) as { redirect_url?: string; message?: string } | null;
      if (!response.ok) {
        throw new Error(payload?.message || t('team-switcher-switch-failed', 'Unable to switch team.'));
      }

      window.location.assign(payload?.redirect_url || '/dashboard.php');
    } catch (error) {
      switchingTeamId = null;
      const message = error instanceof Error
        ? error.message
        : t('team-switcher-switch-failed', 'Unable to switch team.');
      notify.error(message);
    }
  }
</script>

<div class='team-switcher-pane'>
  <div class='team-switcher-controls'>
    <div class='team-switcher-mode-group' role='group' aria-label={t('teams', 'Teams')}>
      <button
        type='button'
        class='team-switcher-mode-btn'
        class:is-selected={viewMode === 'card'}
        aria-pressed={viewMode === 'card'}
        title={t('team-switcher-card-view', 'Card view')}
        aria-label={t('team-switcher-card-view', 'Card view')}
        onclick={() => setViewMode('card')}
      >
        <i class='fas fa-grip fa-fw' aria-hidden='true'></i>
        <span>{t('team-switcher-card-view', 'Card view')}</span>
      </button>
      <button
        type='button'
        class='team-switcher-mode-btn'
        class:is-selected={viewMode === 'tree'}
        aria-pressed={viewMode === 'tree'}
        title={t('team-switcher-tree-view', 'Tree view')}
        aria-label={t('team-switcher-tree-view', 'Tree view')}
        onclick={() => setViewMode('tree')}
      >
        <i class='fas fa-sitemap fa-fw' aria-hidden='true'></i>
        <span>{t('team-switcher-tree-view', 'Tree view')}</span>
      </button>
    </div>

    {#if teams.length >= 4}
      <div class='team-switcher-search'>
        <input
          type='search'
          class='form-control form-control-sm'
          bind:value={filterText}
          placeholder={t('team-switcher-filter', 'Filter teams')}
          aria-label={t('team-switcher-filter', 'Filter teams')}
        />
      </div>
    {/if}
  </div>

  {#if filteredTeams.length === 0}
    <div class='sidebar-empty'>{t('team-switcher-no-results', 'No matching teams.')}</div>
  {:else if viewMode === 'card'}
    <div class='team-card-list' role='list'>
      {#each filteredTeams as team (team.id)}
        {@const isActive = team.id === currentTeamId}
        {@const isPinned = pinnedIds.includes(team.id)}
        {@const isSwitching = switchingTeamId === team.id}
        <div
          class='team-card'
          class:is-active={isActive}
          class:is-loading={isSwitching}
          role='listitem'
        >
          <button
            type='button'
            class='team-card-main'
            disabled={!canSwitch || switchingTeamId !== null}
            aria-current={isActive ? 'true' : undefined}
            title={team.name}
            onclick={() => switchTeam(team.id)}
          >
            <span class={`team-avatar team-avatar-${getTeamAccentIndex(team.id)}`} aria-hidden='true'>
              {#if isSwitching}
                <i class='fas fa-spinner fa-spin'></i>
              {:else}
                {getTeamInitials(team.name)}
              {/if}
            </span>
            <span class='team-card-body'>
              <span class='team-card-name'>{team.name}</span>
              <span class='team-card-meta'>
                <span class='team-role-pill'>{getRoleLabel(team)}</span>
                {#if team.orgid}
                  <span class='team-org-label'>{team.orgid}</span>
                {/if}
              </span>
            </span>
            {#if isActive}
              <i class='fas fa-check fa-fw team-active-check' aria-label={t('team-switcher-current', 'Current')}></i>
            {/if}
          </button>
          <button
            type='button'
            class='team-pin-btn'
            class:is-pinned={isPinned}
            aria-pressed={isPinned}
            title={isPinned ? t('team-switcher-unpin', 'Unpin team') : t('team-switcher-pin', 'Pin team')}
            aria-label={isPinned ? t('team-switcher-unpin', 'Unpin team') : t('team-switcher-pin', 'Pin team')}
            onclick={(event) => togglePin(team.id, event)}
          >
            <i class='fas fa-thumbtack fa-fw' aria-hidden='true'></i>
          </button>
        </div>
      {/each}
    </div>
  {:else}
    <div class='team-tree' role='tree' aria-label={t('teams', 'Teams')}>
      {#each treeGroups as group (group.key)}
        {@const isGroupCollapsed = collapsedGroups.includes(group.key)}
        <div class='team-tree-group' role='treeitem' aria-expanded={!isGroupCollapsed} aria-selected='false'>
          {#if treeGroups.length > 1 || group.isPinnedGroup}
            <button
              type='button'
              class='team-tree-group-toggle'
              aria-expanded={!isGroupCollapsed}
              onclick={() => toggleGroup(group.key)}
            >
              <i class='fas fa-chevron-right fa-fw team-tree-caret' class:is-open={!isGroupCollapsed} aria-hidden='true'></i>
              <i class={`fas ${group.isPinnedGroup ? 'fa-thumbtack' : 'fa-building'} fa-fw`} aria-hidden='true'></i>
              <span class='team-tree-group-label'>{group.label}</span>
              <span class='team-tree-count'>{group.teams.length}</span>
            </button>
          {/if}

          {#if !isGroupCollapsed}
            <div class='team-tree-children' role='group'>
              {#each group.teams as team (team.id)}
                {@const isActive = team.id === currentTeamId}
                {@const isPinned = pinnedIds.includes(team.id)}
                {@const isExpanded = expandedTeamIds.includes(team.id)}
                {@const isSwitching = switchingTeamId === team.id}
                <div class='team-tree-node' role='treeitem' aria-expanded={isExpanded} aria-selected={isActive}>
                  <div class='team-tree-row' class:is-active={isActive}>
                    <button
                      type='button'
                      class='team-tree-expand'
                      aria-expanded={isExpanded}
                      aria-label={team.name}
                      onclick={(event) => toggleTeamBranch(team.id, event)}
                    >
                      <i class='fas fa-chevron-right fa-fw team-tree-caret' class:is-open={isExpanded} aria-hidden='true'></i>
                    </button>
                    <button
                      type='button'
                      class='team-tree-select'
                      disabled={!canSwitch || switchingTeamId !== null}
                      aria-current={isActive ? 'true' : undefined}
                      title={team.name}
                      onclick={() => switchTeam(team.id)}
                    >
                      <span class={`team-avatar team-avatar-sm team-avatar-${getTeamAccentIndex(team.id)}`} aria-hidden='true'>
                        {#if isSwitching}
                          <i class='fas fa-spinner fa-spin'></i>
                        {:else}
                          {getTeamInitials(team.name)}
                        {/if}
                      </span>
                      <span class='team-tree-name'>{team.name}</span>
                      {#if isActive}
                        <i class='fas fa-check fa-fw team-active-check' aria-label={t('team-switcher-current', 'Current')}></i>
                      {/if}
                    </button>
                    <button
                      type='button'
                      class='team-pin-btn'
                      class:is-pinned={isPinned}
                      aria-pressed={isPinned}
                      title={isPinned ? t('team-switcher-unpin', 'Unpin team') : t('team-switcher-pin', 'Pin team')}
                      aria-label={isPinned ? t('team-switcher-unpin', 'Unpin team') : t('team-switcher-pin', 'Pin team')}
                      onclick={(event) => togglePin(team.id, event)}
                    >
                      <i class='fas fa-thumbtack fa-fw' aria-hidden='true'></i>
                    </button>
                  </div>

                  {#if isExpanded}
                    <div class='team-tree-leaves' role='group'>
                      {#each QUICK_DESTINATIONS as dest (dest.path)}
                        <button
                          type='button'
                          class='team-tree-leaf'
                          disabled={!canSwitch || switchingTeamId !== null}
                          onclick={() => switchTeam(team.id, dest.path)}
                        >
                          <i class={`fas ${dest.icon} fa-fw`} aria-hidden='true'></i>
                          <span>{t(dest.key, dest.fallback)}</span>
                        </button>
                      {/each}
                    </div>
                  {/if}
                </div>
              {/each}
            </div>
          {/if}
        </div>
      {/each}
    </div>
  {/if}
</div>
