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

  const t = (key: string, defaultValue: string, opts?: Record<string, unknown>): string =>
    i18next.t(key, { defaultValue, interpolation: { escapeValue: false }, ...opts });

  const pinsStorageKey = () => `team_switcher_pins_${userId}`;

  function readJsonArray<T>(key: string, guard: (item: unknown) => item is T): T[] {
    try {
      const parsed: unknown = JSON.parse(readStorage(key) ?? '[]');
      return Array.isArray(parsed) ? parsed.filter(guard) : [];
    } catch {
      return [];
    }
  }

  const isNumber = (value: unknown): value is number => typeof value === 'number' && Number.isFinite(value);
  const isEditing = new URLSearchParams(window.location.search).get('mode') === 'edit';

  let paneEl = $state<HTMLDivElement | null>(null);
  let filterText = $state('');
  let pendingTeamId = $state<number | null>(null);
  let switchingTeamId = $state<number | null>(null);
  let pinnedIds = $state<number[]>(readJsonArray(pinsStorageKey(), isNumber));

  const filteredTeams = $derived.by(() => {
    const query = filterText.trim().toLocaleLowerCase();
    const list = query === ''
      ? [...teams]
      : teams.filter(team =>
        team.name.toLocaleLowerCase().includes(query)
        || (team.orgid ?? '').toLocaleLowerCase().includes(query),
      );

    // Anchor the active team first, then pinned teams, then alphabetical.
    return list.sort((a, b) => {
      const aActive = a.id === currentTeamId ? 1 : 0;
      const bActive = b.id === currentTeamId ? 1 : 0;
      if (aActive !== bActive) return bActive - aActive;
      const aPinned = pinnedIds.includes(a.id) ? 1 : 0;
      const bPinned = pinnedIds.includes(b.id) ? 1 : 0;
      if (aPinned !== bPinned) return bPinned - aPinned;
      return a.name.localeCompare(b.name);
    });
  });

  // Dismiss inline switch confirmation on Escape or outside click.
  $effect(() => {
    if (pendingTeamId === null) return;
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key === 'Escape' && switchingTeamId === null) {
        event.preventDefault();
        event.stopPropagation();
        pendingTeamId = null;
      }
    };
    const onPointerDown = (event: PointerEvent): void => {
      if (switchingTeamId !== null) return;
      if (paneEl && event.target instanceof Node && !paneEl.contains(event.target)) {
        pendingTeamId = null;
      }
    };
    document.addEventListener('keydown', onKeyDown, true);
    document.addEventListener('pointerdown', onPointerDown);
    return () => {
      document.removeEventListener('keydown', onKeyDown, true);
      document.removeEventListener('pointerdown', onPointerDown);
    };
  });

  function togglePin(teamId: number, event: MouseEvent): void {
    event.stopPropagation();
    pinnedIds = pinnedIds.includes(teamId)
      ? pinnedIds.filter(id => id !== teamId)
      : [...pinnedIds, teamId];
    writeStorage(pinsStorageKey(), JSON.stringify(pinnedIds));
  }

  function requestSwitch(teamId: number): void {
    if (!canSwitch || switchingTeamId !== null || teamId === currentTeamId) {
      return;
    }
    pendingTeamId = pendingTeamId === teamId ? null : teamId;
  }

  function cancelSwitch(): void {
    if (switchingTeamId === null) {
      pendingTeamId = null;
    }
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

  async function switchTeam(teamId: number): Promise<void> {
    if (!canSwitch || switchingTeamId !== null || teamId === currentTeamId) {
      return;
    }

    const csrfToken = document.querySelector('meta[name="csrf-token"]')?.getAttribute('content') ?? '';
    const redirect = `${window.location.pathname}${window.location.search}`;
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
      pendingTeamId = null;
      const message = error instanceof Error
        ? error.message
        : t('team-switcher-switch-failed', 'Unable to switch team.');
      notify.error(message);
    }
  }
</script>

<div class='team-switcher-pane' bind:this={paneEl}>
  {#if teams.length >= 4}
    <div class='team-switcher-search'>
      <input
        type='search'
        class='form-control form-control-sm'
        bind:value={filterText}
        oninput={() => { pendingTeamId = null; }}
        placeholder={t('team-switcher-filter', 'Filter teams')}
        aria-label={t('team-switcher-filter', 'Filter teams')}
      />
    </div>
  {/if}

  {#if filteredTeams.length === 0}
    <div class='sidebar-empty'>{t('team-switcher-no-results', 'No matching teams.')}</div>
  {:else}
    <div class='team-card-list' role='list'>
      {#each filteredTeams as team (team.id)}
        {@const isActive = team.id === currentTeamId}
        {@const isPinned = pinnedIds.includes(team.id)}
        {@const isPending = pendingTeamId === team.id}
        {@const isSwitching = switchingTeamId === team.id}
        <div
          class='team-card'
          class:is-active={isActive}
          class:is-inactive={!isActive}
          class:is-confirming={isPending}
          class:is-loading={isSwitching}
          role='listitem'
        >
          <div class='team-card-row'>
            <button
              type='button'
              class='team-card-main'
              disabled={!canSwitch || switchingTeamId !== null || isActive}
              aria-current={isActive ? 'true' : undefined}
              aria-expanded={!isActive ? isPending : undefined}
              title={team.name}
              onclick={() => requestSwitch(team.id)}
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
                <span class='team-active-pill'>
                  <i class='fas fa-check fa-fw' aria-hidden='true'></i>
                  <span>{t('team-switcher-current', 'Current')}</span>
                </span>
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

          {#if isPending && !isActive}
            <div class='team-confirm-bar' role='group' aria-label={t('team-switcher-confirm', 'Switch to {{team}}?', { team: team.name })}>
              <div class='team-confirm-text'>
                <span>{t('team-switcher-confirm', 'Switch to {{team}}?', { team: team.name })}</span>
                {#if isEditing}
                  <span class='team-confirm-warn'>{t('team-switcher-edit-warning', 'Unsaved edits may be lost.')}</span>
                {/if}
              </div>
              <div class='team-confirm-actions'>
                <button
                  type='button'
                  class='team-confirm-btn team-confirm-go'
                  disabled={switchingTeamId !== null}
                  onclick={() => switchTeam(team.id)}
                >
                  {#if isSwitching}
                    <i class='fas fa-spinner fa-spin fa-fw' aria-hidden='true'></i>
                  {:else}
                    {t('team-switcher-switch', 'Switch')}
                  {/if}
                </button>
                <button
                  type='button'
                  class='team-confirm-btn team-confirm-cancel'
                  disabled={switchingTeamId !== null}
                  onclick={cancelSwitch}
                >
                  {t('cancel', 'Cancel')}
                </button>
              </div>
            </div>
          {/if}
        </div>
      {/each}
    </div>
  {/if}
</div>
