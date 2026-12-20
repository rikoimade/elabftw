<script lang='ts'>
  /**
   * @author Nicolas CARPi / Deltablot
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import { onMount } from 'svelte';
  import { ApiC } from '../api';
  import i18next from '../i18n';
  import { Model } from '../interfaces';
  import type { FolderItem } from '../interfaces';
  import { notify } from '../notify';

  type ConcreteEntityType = 'experiments' | 'items';

  let {
    entityType = 'experiments',
    isAnon = false,
  } = $props<{
    entityType?: ConcreteEntityType;
    isAnon?: boolean;
  }>();

  const t = (key: string, defaultValue: string): string => i18next.t(key, { defaultValue });

  function readParam(name: string): string {
    return new URL(window.location.href).searchParams.get(name)?.trim() ?? '';
  }

  let folders = $state<FolderItem[]>([]);
  let folderParam = $state<string>(readParam('folder'));
  let includeSubfolders = $state<boolean>(readParam('include_subfolders') === '1');

  const foldersById = $derived.by(() => {
    const map = new Map<number, FolderItem>();
    for (const folder of folders) {
      map.set(folder.id, folder);
    }
    return map;
  });

  const activeFolderId = $derived.by((): number | null => {
    if (folderParam === '' || folderParam === 'unfiled' || folderParam === 'null') {
      return null;
    }
    const parsed = Number(folderParam);
    return Number.isInteger(parsed) && parsed > 0 ? parsed : null;
  });

  const isUnfiled = $derived(folderParam === 'unfiled' || folderParam === 'null');
  const isVisible = $derived(activeFolderId !== null || isUnfiled);

  const breadcrumbChain = $derived.by((): FolderItem[] => {
    if (activeFolderId === null) return [];
    const chain: FolderItem[] = [];
    let current = foldersById.get(activeFolderId);
    const seen = new Set<number>();
    while (current && !seen.has(current.id)) {
      seen.add(current.id);
      chain.unshift(current);
      current = current.parent_id !== null ? foldersById.get(current.parent_id) : undefined;
    }
    return chain;
  });

  const childFolders = $derived.by((): FolderItem[] => {
    if (activeFolderId === null) return [];
    return folders
      .filter(f => f.parent_id === activeFolderId)
      .sort((a, b) => a.position - b.position || a.name.localeCompare(b.name));
  });

  async function loadFolders(): Promise<void> {
    try {
      const data = await ApiC.getJson<FolderItem[]>(Model.Folder, {
        entity_type: entityType,
        notifOnError: 0,
      });
      folders = Array.isArray(data) ? data : [];
    } catch {
      folders = [];
    }
  }

  function updateUrl(updates: Record<string, string | null>): void {
    const url = new URL(window.location.href);
    url.searchParams.delete('offset');
    for (const [k, v] of Object.entries(updates)) {
      if (v === null || v === '') url.searchParams.delete(k);
      else url.searchParams.set(k, v);
    }
    window.history.replaceState({}, '', url.toString());
    folderParam = readParam('folder');
    includeSubfolders = readParam('include_subfolders') === '1';
    window.dispatchEvent(new CustomEvent('entity-filters-changed', {
      detail: new URLSearchParams(url.search),
    }));
  }

  function selectFolder(value: string): void {
    if (value === '' || value === 'unfiled') {
      updateUrl({ folder: value || null, include_subfolders: null });
      return;
    }
    updateUrl({
      folder: value,
      include_subfolders: includeSubfolders ? '1' : null,
    });
  }

  function toggleIncludeSubfolders(): void {
    const next = !includeSubfolders;
    includeSubfolders = next;
    if (activeFolderId !== null) {
      updateUrl({ include_subfolders: next ? '1' : null });
    }
  }

  function requestCreateSubfolder(): void {
    window.dispatchEvent(new CustomEvent('sidebar-folder-create-requested', {
      detail: { entityType, parentId: activeFolderId },
    }));
  }

  async function createEntryHere(): Promise<void> {
    if (isAnon) return;
    try {
      const payload: Record<string, unknown> = { notifOnError: 0 };
      if (activeFolderId !== null) {
        payload['folder_id'] = activeFolderId;
      }
      const newId = await ApiC.post2location(entityType, payload);
      if (newId > 0) {
        const page = entityType === 'items' ? 'database.php' : 'experiments.php';
        window.location.assign(`${page}?mode=edit&id=${newId}`);
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : t('error', 'Error');
      notify.error(message);
    }
  }

  onMount(() => {
    void loadFolders();
    const sync = (): void => {
      folderParam = readParam('folder');
      includeSubfolders = readParam('include_subfolders') === '1';
    };
    const reload = (): void => {
      void loadFolders();
    };
    window.addEventListener('popstate', sync);
    window.addEventListener('entity-filters-changed', sync);
    window.addEventListener('entity-folders-changed', reload);
    return () => {
      window.removeEventListener('popstate', sync);
      window.removeEventListener('entity-filters-changed', sync);
      window.removeEventListener('entity-folders-changed', reload);
    };
  });
</script>

{#if isVisible}
  <div class='folder-context-bar mb-3' id='folderContextBar'>
    <div class='folder-context-top'>
      <nav class='explorer-breadcrumb' aria-label={t('folders', 'Folders')}>
        <button type='button' class='explorer-crumb' onclick={() => selectFolder('')}>
          <i class={`fas ${entityType === 'items' ? 'fa-cubes-stacked' : 'fa-flask'} fa-fw`} aria-hidden='true'></i>
          <span>{entityType === 'items' ? t('team-switcher-resources', 'Resources') : t('team-switcher-experiments', 'Experiments')}</span>
        </button>

        {#if isUnfiled}
          <i class='fas fa-chevron-right explorer-crumb-sep' aria-hidden='true'></i>
          <span class='explorer-crumb is-current'>
            <i class='fas fa-inbox fa-fw' aria-hidden='true'></i>
            <span>{t('folder-unfiled', 'Unfiled')}</span>
          </span>
        {:else}
          {#each breadcrumbChain as crumb, idx (crumb.id)}
            <i class='fas fa-chevron-right explorer-crumb-sep' aria-hidden='true'></i>
            <button
              type='button'
              class='explorer-crumb'
              class:is-current={idx === breadcrumbChain.length - 1}
              onclick={() => selectFolder(String(crumb.id))}
            >
              <i
                class='fas fa-folder fa-fw'
                style={crumb.color ? `color: #${crumb.color}` : undefined}
                aria-hidden='true'
              ></i>
              <span>{crumb.name}</span>
            </button>
          {/each}
        {/if}
      </nav>

      <div class='explorer-header-actions'>
        {#if activeFolderId !== null}
          <label class='explorer-subfolders-toggle'>
            <input type='checkbox' checked={includeSubfolders} onchange={toggleIncludeSubfolders} />
            <span>{t('folder-include-subfolders', 'Include subfolders')}</span>
          </label>
        {/if}

        {#if !isAnon && activeFolderId !== null}
          <a
            class='btn btn-sm btn-ghost'
            href={`/graph.php?folder=${activeFolderId}`}
            title={t('graph-open-folder', 'View in graph')}
          >
            <i class='fas fa-diagram-project fa-fw mr-1' aria-hidden='true'></i>
            {t('graph-open-folder', 'View in graph')}
          </a>
          <button type='button' class='btn btn-sm btn-secondary' onclick={requestCreateSubfolder}>
            <i class='fas fa-folder-plus fa-fw mr-1' aria-hidden='true'></i>
            {t('folder-new-subfolder', 'New subfolder')}
          </button>
          <button type='button' class='btn btn-sm btn-primary' onclick={createEntryHere}>
            <i class='fas fa-plus fa-fw mr-1' aria-hidden='true'></i>
            {t('folder-new-entry-here', 'New entry here')}
          </button>
        {/if}

        <button
          type='button'
          class='btn btn-sm btn-ghost'
          title={t('folder-all-entries', 'All entries')}
          aria-label={t('folder-all-entries', 'All entries')}
          onclick={() => selectFolder('')}
        >
          <i class='fas fa-xmark fa-fw' aria-hidden='true'></i>
        </button>
      </div>
    </div>

    {#if childFolders.length > 0}
      <div class='folder-context-subfolders'>
        {#each childFolders as sub (sub.id)}
          <button type='button' class='folder-context-chip' onclick={() => selectFolder(String(sub.id))}>
            <i
              class='fas fa-folder fa-fw'
              style={sub.color ? `color: #${sub.color}` : undefined}
              aria-hidden='true'
            ></i>
            <span>{sub.name}</span>
            {#if sub.entry_count > 0}
              <span class='folder-context-chip-count'>{sub.entry_count}</span>
            {/if}
          </button>
        {/each}
      </div>
    {/if}
  </div>
{/if}
