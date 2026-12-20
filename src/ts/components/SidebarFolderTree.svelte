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
  import { readStorage, writeStorage } from '../localStorage';
  import { notify } from '../notify';

  type ConcreteEntityType = 'experiments' | 'items';

  interface FolderTreeNode extends FolderItem {
    children: FolderTreeNode[];
    totalCount: number;
  }

  const FOLDER_COLORS = [
    '2980b9',
    '27ae60',
    '8e44ad',
    'd35400',
    'c0392b',
    '16a085',
    'f39c12',
    '526273',
  ] as const;

  let {
    entityType = 'experiments',
    page = 'experiments.php',
    currentUserId = 0,
    currentTeam = 0,
    isAnon = false,
  } = $props<{
    entityType?: ConcreteEntityType;
    page?: string;
    currentUserId?: number;
    currentTeam?: number;
    isAnon?: boolean;
  }>();

  const t = (key: string, defaultValue: string, opts?: Record<string, unknown>): string =>
    i18next.t(key, { defaultValue, ...opts });

  const openStorageKey = () => `sidebar_folders_open_${currentUserId}_${currentTeam}_${entityType}`;
  const expandedStorageKey = () => `entity_explorer_expanded_${currentUserId}_${currentTeam}_${entityType}`;

  function isOnMatchingListingPage(): boolean {
    const pathname = window.location.pathname.replace(/^\//, '');
    if (pathname !== page) {
      return false;
    }
    const mode = new URLSearchParams(window.location.search).get('mode');
    return !mode || mode === 'show';
  }

  function readExpandedIds(): number[] {
    try {
      const parsed: unknown = JSON.parse(readStorage(expandedStorageKey()) ?? '[]');
      return Array.isArray(parsed)
        ? parsed.filter((id): id is number => typeof id === 'number' && Number.isFinite(id))
        : [];
    } catch {
      return [];
    }
  }

  function readCurrentFolderParam(): string {
    if (!isOnMatchingListingPage()) {
      return '';
    }
    return new URL(window.location.href).searchParams.get('folder')?.trim() ?? '';
  }

  const savedOpen = readStorage(openStorageKey());
  let isSectionOpen = $state<boolean>(savedOpen !== null ? savedOpen === '1' : isOnMatchingListingPage());
  let folders = $state<FolderItem[]>([]);
  let isLoading = $state<boolean>(false);
  let hasLoaded = $state<boolean>(false);
  let expandedIds = $state<number[]>(readExpandedIds());
  let selectedFolderParam = $state<string>(readCurrentFolderParam());

  let creatingParentId = $state<number | null | undefined>(undefined);
  let newFolderName = $state('');
  let newFolderColor = $state<string>(FOLDER_COLORS[0]);
  let isSaving = $state(false);

  let renamingFolderId = $state<number | null>(null);
  let renameValue = $state('');
  let dragOverTarget = $state<string | null>(null);

  const foldersById = $derived.by(() => {
    const map = new Map<number, FolderItem>();
    for (const folder of folders) {
      map.set(folder.id, folder);
    }
    return map;
  });

  const activeFolderId = $derived.by((): number | null => {
    if (selectedFolderParam === '' || selectedFolderParam === 'unfiled' || selectedFolderParam === 'null') {
      return null;
    }
    const parsed = Number(selectedFolderParam);
    return Number.isInteger(parsed) && parsed > 0 ? parsed : null;
  });

  const isUnfiledSelected = $derived(
    selectedFolderParam === 'unfiled' || selectedFolderParam === 'null',
  );

  const folderTree = $derived.by((): FolderTreeNode[] => {
    const nodes = new Map<number, FolderTreeNode>();
    for (const folder of folders) {
      nodes.set(folder.id, { ...folder, children: [], totalCount: folder.entry_count });
    }
    const roots: FolderTreeNode[] = [];
    for (const node of nodes.values()) {
      if (node.parent_id !== null && nodes.has(node.parent_id)) {
        nodes.get(node.parent_id)!.children.push(node);
      } else {
        roots.push(node);
      }
    }
    const sortAndRollup = (list: FolderTreeNode[]): number => {
      list.sort((a, b) => a.position - b.position || a.name.localeCompare(b.name));
      let sum = 0;
      for (const item of list) {
        item.totalCount = item.entry_count + sortAndRollup(item.children);
        sum += item.totalCount;
      }
      return sum;
    };
    sortAndRollup(roots);
    return roots;
  });

  function ensureAncestorsExpanded(folderId: number): void {
    const next = new Set(expandedIds);
    let current = foldersById.get(folderId);
    let changed = false;
    while (current && current.parent_id !== null) {
      if (!next.has(current.parent_id)) {
        next.add(current.parent_id);
        changed = true;
      }
      current = foldersById.get(current.parent_id);
    }
    if (changed) {
      expandedIds = [...next];
      writeStorage(expandedStorageKey(), JSON.stringify(expandedIds));
    }
  }

  async function loadFolders(): Promise<void> {
    isLoading = true;
    try {
      const data = await ApiC.getJson<FolderItem[]>(Model.Folder, {
        entity_type: entityType,
        notifOnError: 0,
      });
      folders = Array.isArray(data) ? data : [];
      hasLoaded = true;
      if (activeFolderId !== null) {
        ensureAncestorsExpanded(activeFolderId);
      }
    } catch {
      folders = [];
    } finally {
      isLoading = false;
    }
  }

  function toggleSection(): void {
    isSectionOpen = !isSectionOpen;
    writeStorage(openStorageKey(), isSectionOpen ? '1' : '0');
    if (isSectionOpen && !hasLoaded) {
      void loadFolders();
    }
  }

  function toggleExpand(folderId: number, event: MouseEvent): void {
    event.stopPropagation();
    expandedIds = expandedIds.includes(folderId)
      ? expandedIds.filter(id => id !== folderId)
      : [...expandedIds, folderId];
    writeStorage(expandedStorageKey(), JSON.stringify(expandedIds));
  }

  function navigateToFolder(folderValue: string): void {
    if (isOnMatchingListingPage()) {
      const url = new URL(window.location.href);
      url.searchParams.delete('offset');
      if (folderValue === '') {
        url.searchParams.delete('folder');
        url.searchParams.delete('include_subfolders');
      } else {
        url.searchParams.set('folder', folderValue);
        if (folderValue === 'unfiled') {
          url.searchParams.delete('include_subfolders');
        }
      }
      window.history.replaceState({}, '', url.toString());
      selectedFolderParam = folderValue;
      const numericId = Number(folderValue);
      if (Number.isInteger(numericId) && numericId > 0) {
        ensureAncestorsExpanded(numericId);
      }
      window.dispatchEvent(new CustomEvent('entity-filters-changed', {
        detail: new URLSearchParams(url.search),
      }));
      return;
    }

    const target = folderValue === ''
      ? `/${page}`
      : `/${page}?folder=${encodeURIComponent(folderValue)}`;
    window.location.assign(target);
  }

  function startCreate(parentId: number | null, event?: MouseEvent): void {
    event?.stopPropagation();
    if (isAnon) return;
    if (!isSectionOpen) {
      isSectionOpen = true;
      writeStorage(openStorageKey(), '1');
    }
    creatingParentId = parentId;
    newFolderName = '';
    newFolderColor = FOLDER_COLORS[folders.length % FOLDER_COLORS.length];
    if (parentId !== null && !expandedIds.includes(parentId)) {
      expandedIds = [...expandedIds, parentId];
      writeStorage(expandedStorageKey(), JSON.stringify(expandedIds));
    }
  }

  function cancelCreate(): void {
    creatingParentId = undefined;
    newFolderName = '';
  }

  async function submitCreate(event: Event): Promise<void> {
    event.preventDefault();
    const trimmed = newFolderName.trim();
    if (trimmed === '' || isSaving) return;
    isSaving = true;
    try {
      const newId = await ApiC.post2location(Model.Folder, {
        name: trimmed,
        entity_type: entityType,
        parent_id: creatingParentId ?? null,
        color: newFolderColor,
      });
      creatingParentId = undefined;
      newFolderName = '';
      await loadFolders();
      window.dispatchEvent(new CustomEvent('entity-folders-changed'));
      if (newId > 0 && isOnMatchingListingPage()) {
        navigateToFolder(String(newId));
      }
    } finally {
      isSaving = false;
    }
  }

  function startRename(folder: FolderItem, event: MouseEvent): void {
    event.stopPropagation();
    if (isAnon) return;
    renamingFolderId = folder.id;
    renameValue = folder.name;
  }

  function cancelRename(): void {
    renamingFolderId = null;
    renameValue = '';
  }

  async function submitRename(folderId: number, event: Event): Promise<void> {
    event.preventDefault();
    const trimmed = renameValue.trim();
    if (trimmed === '' || isSaving) return;
    isSaving = true;
    try {
      await ApiC.patch(`${Model.Folder}/${folderId}`, { name: trimmed });
      renamingFolderId = null;
      renameValue = '';
      await loadFolders();
      window.dispatchEvent(new CustomEvent('entity-folders-changed'));
      window.dispatchEvent(new CustomEvent('entity-filters-changed'));
    } finally {
      isSaving = false;
    }
  }

  async function deleteFolder(folder: FolderItem, event: MouseEvent): Promise<void> {
    event.stopPropagation();
    if (isAnon) return;
    const message = t(
      'folder-delete-confirm',
      'Delete folder {{name}}? Entries inside will not be deleted.',
      { name: folder.name },
    );
    if (!window.confirm(message)) return;
    await ApiC.delete(`${Model.Folder}/${folder.id}`);
    const fallbackParent = folder.parent_id !== null ? String(folder.parent_id) : '';
    await loadFolders();
    window.dispatchEvent(new CustomEvent('entity-folders-changed'));
    if (activeFolderId === folder.id && isOnMatchingListingPage()) {
      navigateToFolder(fallbackParent);
    } else if (isOnMatchingListingPage()) {
      window.dispatchEvent(new CustomEvent('entity-filters-changed'));
    }
  }

  function onFolderDragStart(folder: FolderItem, event: DragEvent): void {
    if (isAnon || !event.dataTransfer) return;
    event.dataTransfer.setData('application/x-elab-folder', JSON.stringify({ id: folder.id, type: entityType }));
    event.dataTransfer.effectAllowed = 'move';
  }

  function handleDragOver(targetKey: string, event: DragEvent): void {
    if (isAnon || !event.dataTransfer) return;
    const types = Array.from(event.dataTransfer.types);
    if (types.includes('application/x-elab-entity') || types.includes('application/x-elab-folder')) {
      event.preventDefault();
      event.dataTransfer.dropEffect = 'move';
      dragOverTarget = targetKey;
    }
  }

  function handleDragLeave(targetKey: string): void {
    if (dragOverTarget === targetKey) {
      dragOverTarget = null;
    }
  }

  async function handleDrop(targetFolderId: number | null, targetKey: string, event: DragEvent): Promise<void> {
    event.preventDefault();
    if (dragOverTarget === targetKey) {
      dragOverTarget = null;
    }
    if (isAnon || !event.dataTransfer) return;

    const entityDataRaw = event.dataTransfer.getData('application/x-elab-entity');
    if (entityDataRaw) {
      try {
        const parsed = JSON.parse(entityDataRaw) as { id?: number; ids?: number[]; type?: string };
        const ids = Array.isArray(parsed.ids) && parsed.ids.length > 0
          ? parsed.ids.filter((val): val is number => typeof val === 'number' && val > 0)
          : (parsed.id && parsed.id > 0 ? [parsed.id] : []);
        if (ids.length > 0 && parsed.type === entityType) {
          await Promise.all(
            ids.map(id => ApiC.patch(`${entityType}/${id}`, {
              folder_id: targetFolderId ?? 0,
              notifOnSaved: ids.length > 1 ? 0 : 1,
            })),
          );
          if (ids.length > 1) {
            notify.success();
          }
          await loadFolders();
          window.dispatchEvent(new CustomEvent('entity-folders-changed'));
          window.dispatchEvent(new CustomEvent('entity-filters-changed'));
          if (ids.length > 1) {
            window.dispatchEvent(new CustomEvent('entities-selection-cleared'));
          }
        }
      } catch {
        // ApiC notifies on errors
      }
      return;
    }

    const folderDataRaw = event.dataTransfer.getData('application/x-elab-folder');
    if (folderDataRaw) {
      try {
        const parsed = JSON.parse(folderDataRaw) as { id?: number; type?: string };
        if (parsed.id && parsed.type === entityType && parsed.id !== targetFolderId) {
          await ApiC.patch(`${Model.Folder}/${parsed.id}`, { parent_id: targetFolderId });
          await loadFolders();
          window.dispatchEvent(new CustomEvent('entity-folders-changed'));
          window.dispatchEvent(new CustomEvent('entity-filters-changed'));
        }
      } catch {
        // ApiC notifies on errors
      }
    }
  }

  onMount(() => {
    if (isSectionOpen) {
      void loadFolders();
    }

    const syncSelection = (): void => {
      selectedFolderParam = readCurrentFolderParam();
      if (activeFolderId !== null) {
        ensureAncestorsExpanded(activeFolderId);
      }
    };
    const handleReload = (): void => {
      if (hasLoaded || isSectionOpen) {
        void loadFolders();
      }
    };
    const handleCreateRequest = (event: Event): void => {
      const detail = (event as CustomEvent<{ entityType?: string; parentId?: number | null }>).detail;
      if (detail?.entityType === entityType) {
        startCreate(detail.parentId ?? null);
      }
    };

    window.addEventListener('popstate', syncSelection);
    window.addEventListener('entity-filters-changed', syncSelection);
    window.addEventListener('entity-folders-changed', handleReload);
    window.addEventListener('sidebar-folder-create-requested', handleCreateRequest);

    return () => {
      window.removeEventListener('popstate', syncSelection);
      window.removeEventListener('entity-filters-changed', syncSelection);
      window.removeEventListener('entity-folders-changed', handleReload);
      window.removeEventListener('sidebar-folder-create-requested', handleCreateRequest);
    };
  });
</script>

{#snippet sidebarFolderNode(node: FolderTreeNode)}
  {@const isExpanded = expandedIds.includes(node.id)}
  {@const isSelected = activeFolderId === node.id}
  {@const dropKey = `sb-folder:${node.id}`}
  <div class='sft-branch' role='treeitem' tabindex='-1' aria-expanded={node.children.length > 0 ? isExpanded : undefined} aria-selected={isSelected}>
    <div
      class='sft-row'
      class:is-selected={isSelected}
      class:is-drop-target={dragOverTarget === dropKey}
      role='group'
      draggable={!isAnon}
      ondragstart={(event) => onFolderDragStart(node, event)}
      ondragover={(event) => handleDragOver(dropKey, event)}
      ondragleave={() => handleDragLeave(dropKey)}
      ondrop={(event) => handleDrop(node.id, dropKey, event)}
    >
      {#if node.children.length > 0}
        <button
          type='button'
          class='sft-caret-btn'
          aria-expanded={isExpanded}
          aria-label={node.name}
          onclick={(event) => toggleExpand(node.id, event)}
        >
          <i class='fas fa-chevron-right fa-fw' class:is-open={isExpanded} aria-hidden='true'></i>
        </button>
      {:else}
        <span class='sft-caret-spacer' aria-hidden='true'></span>
      {/if}

      {#if renamingFolderId === node.id}
        <form class='sft-inline-form' onsubmit={(event) => submitRename(node.id, event)}>
          <input
            type='text'
            class='form-control form-control-sm'
            bind:value={renameValue}
            maxlength='255'
            aria-label={t('folder-rename', 'Rename folder')}
          />
          <button type='submit' class='sft-action-btn' disabled={isSaving} title={t('save', 'Save')}>
            <i class='fas fa-check fa-fw' aria-hidden='true'></i>
          </button>
          <button type='button' class='sft-action-btn' onclick={cancelRename} title={t('cancel', 'Cancel')}>
            <i class='fas fa-xmark fa-fw' aria-hidden='true'></i>
          </button>
        </form>
      {:else}
        <button
          type='button'
          class='sft-label-btn'
          title={node.full_path}
          onclick={() => navigateToFolder(String(node.id))}
        >
          <i
            class={`fas ${isSelected || isExpanded ? 'fa-folder-open' : 'fa-folder'} fa-fw sft-folder-icon`}
            style={node.color ? `color: #${node.color}` : undefined}
            aria-hidden='true'
          ></i>
          <span class='sft-name'>{node.name}</span>
          {#if node.totalCount > 0}
            <span class='sft-count'>{node.totalCount}</span>
          {/if}
        </button>

        {#if !isAnon}
          <div class='sft-actions'>
            <button
              type='button'
              class='sft-action-btn'
              title={t('folder-new-subfolder', 'New subfolder')}
              aria-label={t('folder-new-subfolder', 'New subfolder')}
              onclick={(event) => startCreate(node.id, event)}
            >
              <i class='fas fa-folder-plus fa-fw' aria-hidden='true'></i>
            </button>
            <button
              type='button'
              class='sft-action-btn'
              title={t('folder-rename', 'Rename folder')}
              aria-label={t('folder-rename', 'Rename folder')}
              onclick={(event) => startRename(node, event)}
            >
              <i class='fas fa-pen fa-fw' aria-hidden='true'></i>
            </button>
            <button
              type='button'
              class='sft-action-btn sft-action-danger'
              title={t('delete', 'Delete')}
              aria-label={t('delete', 'Delete')}
              onclick={(event) => deleteFolder(node, event)}
            >
              <i class='fas fa-trash-can fa-fw' aria-hidden='true'></i>
            </button>
          </div>
        {/if}
      {/if}
    </div>

    {#if creatingParentId === node.id}
      <form class='sft-create-form sft-create-nested' onsubmit={submitCreate}>
        <input
          type='text'
          class='form-control form-control-sm'
          bind:value={newFolderName}
          placeholder={t('folder-name-placeholder', 'Folder name')}
          aria-label={t('folder-name-placeholder', 'Folder name')}
          maxlength='255'
        />
        <div class='sft-create-footer'>
          <div class='sft-swatches'>
            {#each FOLDER_COLORS as hex (hex)}
              <button
                type='button'
                class='sft-swatch'
                class:is-selected={newFolderColor === hex}
                style={`background-color: #${hex}`}
                aria-label={`#${hex}`}
                onclick={() => { newFolderColor = hex; }}
              ></button>
            {/each}
          </div>
          <div class='sft-create-btns'>
            <button type='submit' class='btn btn-sm btn-primary' disabled={isSaving || newFolderName.trim() === ''}>{t('add', 'Add')}</button>
            <button type='button' class='btn btn-sm btn-ghost' onclick={cancelCreate}>{t('cancel', 'Cancel')}</button>
          </div>
        </div>
      </form>
    {/if}

    {#if node.children.length > 0 && isExpanded}
      <div class='sft-children' role='group'>
        {#each node.children as child (child.id)}
          {@render sidebarFolderNode(child)}
        {/each}
      </div>
    {/if}
  </div>
{/snippet}

<div class='sidebar-folder-tree'>
  <div class='sidebar-browse-row sft-header-row'>
    <button
      type='button'
      class='sidebar-link sft-header-toggle'
      aria-expanded={isSectionOpen}
      onclick={toggleSection}
    >
      <i class='fas fa-folder-tree fa-fw' aria-hidden='true'></i>
      <span class='sidebar-label'>{t('folders', 'Folders')}</span>
      <i class='fas fa-chevron-down fa-fw sidebar-chevron' aria-hidden='true'></i>
    </button>
    {#if !isAnon}
      <button
        type='button'
        class='sidebar-icon-button sft-add-btn'
        title={t('folder-new', 'New folder')}
        aria-label={t('folder-new', 'New folder')}
        onclick={(event) => startCreate(null, event)}
      >
        <i class='fas fa-folder-plus fa-fw' aria-hidden='true'></i>
      </button>
    {/if}
  </div>

  {#if isSectionOpen}
    <div class='sft-body'>
      {#if creatingParentId === null}
        <form class='sft-create-form' onsubmit={submitCreate}>
          <input
            type='text'
            class='form-control form-control-sm'
            bind:value={newFolderName}
            placeholder={t('folder-name-placeholder', 'Folder name')}
            aria-label={t('folder-name-placeholder', 'Folder name')}
            maxlength='255'
          />
          <div class='sft-create-footer'>
            <div class='sft-swatches'>
              {#each FOLDER_COLORS as hex (hex)}
                <button
                  type='button'
                  class='sft-swatch'
                  class:is-selected={newFolderColor === hex}
                  style={`background-color: #${hex}`}
                  aria-label={`#${hex}`}
                  onclick={() => { newFolderColor = hex; }}
                ></button>
              {/each}
            </div>
            <div class='sft-create-btns'>
              <button type='submit' class='btn btn-sm btn-primary' disabled={isSaving || newFolderName.trim() === ''}>{t('add', 'Add')}</button>
              <button type='button' class='btn btn-sm btn-ghost' onclick={cancelCreate}>{t('cancel', 'Cancel')}</button>
            </div>
          </div>
        </form>
      {/if}

      <div class='sft-tree' role='tree' aria-label={t('folders', 'Folders')}>
        <div
          class='sft-row'
          class:is-selected={isUnfiledSelected}
          class:is-drop-target={dragOverTarget === 'sb-unfiled'}
          role='treeitem'
          tabindex='-1'
          aria-selected={isUnfiledSelected}
          ondragover={(event) => handleDragOver('sb-unfiled', event)}
          ondragleave={() => handleDragLeave('sb-unfiled')}
          ondrop={(event) => handleDrop(null, 'sb-unfiled', event)}
        >
          <span class='sft-caret-spacer' aria-hidden='true'></span>
          <button type='button' class='sft-label-btn' onclick={() => navigateToFolder('unfiled')}>
            <i class='fas fa-inbox fa-fw sft-folder-icon' aria-hidden='true'></i>
            <span class='sft-name'>{t('folder-unfiled', 'Unfiled')}</span>
          </button>
        </div>

        {#if isLoading && !hasLoaded}
          <div class='sft-hint'>{t('loading', 'Loading')}...</div>
        {:else if folderTree.length === 0}
          <div class='sft-hint'>{t('folder-empty-hint', 'No folders yet. Create one to organize entries into directories.')}</div>
        {:else}
          {#each folderTree as node (node.id)}
            {@render sidebarFolderNode(node)}
          {/each}
        {/if}
      </div>
    </div>
  {/if}
</div>
