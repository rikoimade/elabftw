<script lang='ts'>
  /**
   * @author Nicolas CARPi / Deltablot
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import { onMount } from 'svelte';
  import type { Writable } from 'svelte/store';
  import { ApiC } from '../api';
  import i18next from '../i18n';
  import { Model } from '../interfaces';
  import { readStorage, writeStorage } from '../localStorage';
  import { notify } from '../notify';
  import EntityList from './EntityList.svelte';

  type ConcreteEntityType = 'experiments' | 'items';
  type BrowseMode = 'folders' | 'categories' | 'status';

  export interface FolderItem {
    id: number;
    team: number;
    entity_type: ConcreteEntityType;
    parent_id: number | null;
    name: string;
    color: string | null;
    position: number;
    userid: number;
    full_path: string;
    depth: number;
    entry_count: number;
  }

  interface FolderTreeNode extends FolderItem {
    children: FolderTreeNode[];
    totalCount: number;
  }

  interface VirtualGroupOption {
    value: string;
    label: string;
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
    limit = 15,
    order = 'date',
    sort = 'desc',
    searchQuery,
    queryPending,
    selectedEntities,
    currentUserId = null,
    currentTeam = null,
    isAnon = false,
    onInitialLoadDone,
  } = $props<{
    entityType?: ConcreteEntityType;
    limit?: number;
    order?: string;
    sort?: string;
    searchQuery: Writable<string>;
    queryPending?: Writable<boolean>;
    selectedEntities: Writable<string[]>;
    currentUserId?: number | null;
    currentTeam?: number | null;
    isAnon?: boolean;
    onInitialLoadDone?: () => void;
  }>();

  const t = (key: string, defaultValue: string, opts?: Record<string, unknown>): string =>
    i18next.t(key, { defaultValue, ...opts });

  const expandedStorageKey = () => `entity_explorer_expanded_${currentUserId ?? 0}_${currentTeam ?? 0}_${entityType}`;
  const browseModeStorageKey = () => `entity_explorer_mode_${currentUserId ?? 0}_${entityType}`;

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

  function readUrlParam(name: string): string {
    return new URL(window.location.href).searchParams.get(name)?.trim() ?? '';
  }

  const savedBrowseMode = readStorage(browseModeStorageKey());
  let browseMode = $state<BrowseMode>(
    savedBrowseMode === 'categories' || savedBrowseMode === 'status' ? savedBrowseMode : 'folders',
  );
  let folders = $state<FolderItem[]>([]);
  let isLoadingFolders = $state(true);
  let folderFilterText = $state('');
  let expandedIds = $state<number[]>(readExpandedIds());
  let selectedFolderParam = $state<string>(readUrlParam('folder'));
  let includeSubfolders = $state<boolean>(readUrlParam('include_subfolders') === '1');
  let selectedCategoryParam = $state<string>(readUrlParam('category'));
  let selectedStatusParam = $state<string>(readUrlParam('status'));

  // Inline create / rename form state
  let creatingParentId = $state<number | null | undefined>(undefined);
  let newFolderName = $state('');
  let newFolderColor = $state<string>(FOLDER_COLORS[0]);
  let isSavingFolder = $state(false);

  let renamingFolderId = $state<number | null>(null);
  let renameValue = $state('');

  // Drag & drop visual highlight target: 'root' | 'unfiled' | `folder:${id}` | null
  let dragOverTarget = $state<string | null>(null);

  let categoryOptions = $state<VirtualGroupOption[]>([]);
  let statusOptions = $state<VirtualGroupOption[]>([]);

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
    const query = folderFilterText.trim().toLocaleLowerCase();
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

    if (query === '') {
      return roots;
    }

    const filterNodes = (list: FolderTreeNode[]): FolderTreeNode[] => {
      const matched: FolderTreeNode[] = [];
      for (const node of list) {
        const filteredChildren = filterNodes(node.children);
        if (node.name.toLocaleLowerCase().includes(query) || filteredChildren.length > 0) {
          matched.push({ ...node, children: filteredChildren });
        }
      }
      return matched;
    };

    return filterNodes(roots);
  });

  const breadcrumbChain = $derived.by((): FolderItem[] => {
    if (activeFolderId === null) {
      return [];
    }
    const chain: FolderItem[] = [];
    let current = foldersById.get(activeFolderId);
    const guard = new Set<number>();
    while (current && !guard.has(current.id)) {
      guard.add(current.id);
      chain.unshift(current);
      current = current.parent_id !== null ? foldersById.get(current.parent_id) : undefined;
    }
    return chain;
  });

  const currentSubfolders = $derived.by((): FolderTreeNode[] => {
    if (browseMode !== 'folders' || isUnfiledSelected) {
      return [];
    }
    if (activeFolderId === null) {
      return folderTree;
    }
    const findNode = (list: FolderTreeNode[], id: number): FolderTreeNode | null => {
      for (const node of list) {
        if (node.id === id) return node;
        const found = findNode(node.children, id);
        if (found) return found;
      }
      return null;
    };
    return findNode(folderTree, activeFolderId)?.children ?? [];
  });

  function readSelectOptions(selectId: string): VirtualGroupOption[] {
    const select = document.getElementById(selectId) as HTMLSelectElement | null;
    if (!select) return [];
    const options: VirtualGroupOption[] = [];
    for (const opt of Array.from(select.options)) {
      if (opt.value === '' || opt.disabled) continue;
      options.push({
        value: opt.value,
        label: (opt.textContent ?? '').trim(),
      });
    }
    return options;
  }

  function syncStateFromUrl(): void {
    selectedFolderParam = readUrlParam('folder');
    includeSubfolders = readUrlParam('include_subfolders') === '1';
    selectedCategoryParam = readUrlParam('category');
    selectedStatusParam = readUrlParam('status');
  }

  function updateUrlParams(updates: Record<string, string | null>): void {
    const url = new URL(window.location.href);
    url.searchParams.delete('offset');
    for (const [key, value] of Object.entries(updates)) {
      if (value === null || value === '') {
        url.searchParams.delete(key);
      } else {
        url.searchParams.set(key, value);
      }
    }
    window.history.replaceState({}, '', url.toString());
    syncStateFromUrl();
    window.dispatchEvent(new CustomEvent('entity-filters-changed', {
      detail: new URLSearchParams(url.search),
    }));
  }

  function setBrowseMode(next: BrowseMode): void {
    browseMode = next;
    writeStorage(browseModeStorageKey(), next);
  }

  function selectFolder(folderValue: string): void {
    if (folderValue === '' || folderValue === 'unfiled') {
      updateUrlParams({ folder: folderValue || null, include_subfolders: null });
      return;
    }
    const id = Number(folderValue);
    if (Number.isInteger(id) && id > 0) {
      ensureAncestorsExpanded(id);
    }
    updateUrlParams({
      folder: folderValue,
      include_subfolders: includeSubfolders ? '1' : null,
    });
  }

  function toggleIncludeSubfolders(): void {
    const next = !includeSubfolders;
    includeSubfolders = next;
    if (activeFolderId !== null) {
      updateUrlParams({ include_subfolders: next ? '1' : null });
    }
  }

  function selectVirtualCategory(value: string): void {
    updateUrlParams({ category: value || null });
  }

  function selectVirtualStatus(value: string): void {
    updateUrlParams({ status: value || null });
  }

  function toggleExpand(folderId: number, event: MouseEvent): void {
    event.stopPropagation();
    expandedIds = expandedIds.includes(folderId)
      ? expandedIds.filter(id => id !== folderId)
      : [...expandedIds, folderId];
    writeStorage(expandedStorageKey(), JSON.stringify(expandedIds));
  }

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
    isLoadingFolders = true;
    try {
      const data = await ApiC.getJson<FolderItem[]>(Model.Folder, {
        entity_type: entityType,
        notifOnError: 0,
      });
      folders = Array.isArray(data) ? data : [];
      if (activeFolderId !== null) {
        ensureAncestorsExpanded(activeFolderId);
      }
    } catch {
      folders = [];
    } finally {
      isLoadingFolders = false;
    }
  }

  function startCreateFolder(parentId: number | null, event?: MouseEvent): void {
    event?.stopPropagation();
    if (isAnon) return;
    creatingParentId = parentId;
    newFolderName = '';
    newFolderColor = FOLDER_COLORS[folders.length % FOLDER_COLORS.length];
    if (parentId !== null && !expandedIds.includes(parentId)) {
      expandedIds = [...expandedIds, parentId];
      writeStorage(expandedStorageKey(), JSON.stringify(expandedIds));
    }
  }

  function cancelCreateFolder(): void {
    creatingParentId = undefined;
    newFolderName = '';
  }

  async function submitCreateFolder(event: Event): Promise<void> {
    event.preventDefault();
    const trimmed = newFolderName.trim();
    if (trimmed === '' || isSavingFolder) {
      return;
    }
    isSavingFolder = true;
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
      if (newId > 0) {
        selectFolder(String(newId));
      }
    } finally {
      isSavingFolder = false;
    }
  }

  function startRenameFolder(folder: FolderItem, event: MouseEvent): void {
    event.stopPropagation();
    if (isAnon) return;
    renamingFolderId = folder.id;
    renameValue = folder.name;
  }

  function cancelRenameFolder(): void {
    renamingFolderId = null;
    renameValue = '';
  }

  async function submitRenameFolder(folderId: number, event: Event): Promise<void> {
    event.preventDefault();
    const trimmed = renameValue.trim();
    if (trimmed === '' || isSavingFolder) {
      return;
    }
    isSavingFolder = true;
    try {
      await ApiC.patch(`${Model.Folder}/${folderId}`, { name: trimmed });
      renamingFolderId = null;
      renameValue = '';
      await loadFolders();
      window.dispatchEvent(new CustomEvent('entity-filters-changed'));
    } finally {
      isSavingFolder = false;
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
    if (!window.confirm(message)) {
      return;
    }
    await ApiC.delete(`${Model.Folder}/${folder.id}`);
    const fallbackParent = folder.parent_id !== null ? String(folder.parent_id) : '';
    await loadFolders();
    if (activeFolderId === folder.id) {
      selectFolder(fallbackParent);
    } else {
      window.dispatchEvent(new CustomEvent('entity-filters-changed'));
    }
  }

  async function createEntryInCurrentFolder(): Promise<void> {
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
      // If the team enforces creating from a template, fall back to the Create modal or notify.
      const message = error instanceof Error ? error.message : t('error', 'Error');
      notify.error(message);
    }
  }

  function onFolderDragStart(folder: FolderItem, event: DragEvent): void {
    if (isAnon || !event.dataTransfer) return;
    event.dataTransfer.setData('application/x-elab-folder', JSON.stringify({ id: folder.id }));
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
        const parsed = JSON.parse(entityDataRaw) as { id?: number; type?: string };
        if (parsed.id && parsed.type === entityType) {
          await ApiC.patch(`${entityType}/${parsed.id}`, {
            folder_id: targetFolderId ?? 0,
          });
          await loadFolders();
          window.dispatchEvent(new CustomEvent('entity-filters-changed'));
        }
      } catch {
        // ApiC reports server errors via notify.error
      }
      return;
    }

    const folderDataRaw = event.dataTransfer.getData('application/x-elab-folder');
    if (folderDataRaw) {
      try {
        const parsed = JSON.parse(folderDataRaw) as { id?: number };
        if (parsed.id && parsed.id !== targetFolderId) {
          await ApiC.patch(`${Model.Folder}/${parsed.id}`, {
            parent_id: targetFolderId,
          });
          await loadFolders();
          window.dispatchEvent(new CustomEvent('entity-filters-changed'));
        }
      } catch {
        // ApiC reports cycle or depth errors via notify.error
      }
    }
  }

  onMount(() => {
    categoryOptions = readSelectOptions('categoryFilter');
    statusOptions = readSelectOptions('statusFilter');
    void loadFolders();

    const handleFilterSync = (): void => {
      syncStateFromUrl();
    };
    const handleReloadFolders = (): void => {
      void loadFolders();
    };

    window.addEventListener('popstate', handleFilterSync);
    window.addEventListener('entity-filters-changed', handleFilterSync);
    window.addEventListener('entity-folders-changed', handleReloadFolders);

    return () => {
      window.removeEventListener('popstate', handleFilterSync);
      window.removeEventListener('entity-filters-changed', handleFilterSync);
      window.removeEventListener('entity-folders-changed', handleReloadFolders);
    };
  });
</script>

{#snippet folderNode(node: FolderTreeNode)}
  {@const isExpanded = expandedIds.includes(node.id) || folderFilterText.trim() !== ''}
  {@const isSelected = activeFolderId === node.id}
  {@const dropKey = `folder:${node.id}`}
  <div class='explorer-tree-branch' role='treeitem' tabindex='-1' aria-expanded={node.children.length > 0 ? isExpanded : undefined} aria-selected={isSelected}>
    <div
      class='explorer-tree-row'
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
          class='explorer-tree-caret-btn'
          aria-expanded={isExpanded}
          aria-label={node.name}
          onclick={(event) => toggleExpand(node.id, event)}
        >
          <i class='fas fa-chevron-right fa-fw' class:is-open={isExpanded} aria-hidden='true'></i>
        </button>
      {:else}
        <span class='explorer-tree-caret-spacer' aria-hidden='true'></span>
      {/if}

      {#if renamingFolderId === node.id}
        <form class='explorer-inline-form' onsubmit={(event) => submitRenameFolder(node.id, event)}>
          <input
            type='text'
            class='form-control form-control-sm'
            bind:value={renameValue}
            maxlength='255'
            aria-label={t('folder-rename', 'Rename folder')}
          />
          <button type='submit' class='btn btn-sm btn-primary' disabled={isSavingFolder} title={t('save', 'Save')}>
            <i class='fas fa-check fa-fw' aria-hidden='true'></i>
          </button>
          <button type='button' class='btn btn-sm btn-ghost' onclick={cancelRenameFolder} title={t('cancel', 'Cancel')}>
            <i class='fas fa-xmark fa-fw' aria-hidden='true'></i>
          </button>
        </form>
      {:else}
        <button
          type='button'
          class='explorer-tree-label-btn'
          title={node.full_path}
          onclick={() => selectFolder(String(node.id))}
        >
          <i
            class={`fas ${isSelected || isExpanded ? 'fa-folder-open' : 'fa-folder'} fa-fw explorer-folder-icon`}
            style={node.color ? `color: #${node.color}` : undefined}
            aria-hidden='true'
          ></i>
          <span class='explorer-tree-name'>{node.name}</span>
          {#if node.totalCount > 0}
            <span class='explorer-tree-count'>{node.totalCount}</span>
          {/if}
        </button>

        {#if !isAnon}
          <div class='explorer-row-actions'>
            <button
              type='button'
              class='explorer-icon-btn'
              title={t('folder-new-subfolder', 'New subfolder')}
              aria-label={t('folder-new-subfolder', 'New subfolder')}
              onclick={(event) => startCreateFolder(node.id, event)}
            >
              <i class='fas fa-folder-plus fa-fw' aria-hidden='true'></i>
            </button>
            <button
              type='button'
              class='explorer-icon-btn'
              title={t('folder-rename', 'Rename folder')}
              aria-label={t('folder-rename', 'Rename folder')}
              onclick={(event) => startRenameFolder(node, event)}
            >
              <i class='fas fa-pen fa-fw' aria-hidden='true'></i>
            </button>
            <button
              type='button'
              class='explorer-icon-btn explorer-icon-btn-danger'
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
      <form class='explorer-create-form explorer-create-nested' onsubmit={submitCreateFolder}>
        <input
          type='text'
          class='form-control form-control-sm'
          bind:value={newFolderName}
          placeholder={t('folder-name-placeholder', 'Folder name')}
          aria-label={t('folder-name-placeholder', 'Folder name')}
          maxlength='255'
        />
        <div class='explorer-create-footer'>
          <div class='explorer-color-swatches'>
            {#each FOLDER_COLORS as hex (hex)}
              <button
                type='button'
                class='explorer-color-swatch'
                class:is-selected={newFolderColor === hex}
                style={`background-color: #${hex}`}
                aria-label={`#${hex}`}
                onclick={() => { newFolderColor = hex; }}
              ></button>
            {/each}
          </div>
          <div class='explorer-create-buttons'>
            <button type='submit' class='btn btn-sm btn-primary' disabled={isSavingFolder || newFolderName.trim() === ''}>
              {t('add', 'Add')}
            </button>
            <button type='button' class='btn btn-sm btn-ghost' onclick={cancelCreateFolder}>
              {t('cancel', 'Cancel')}
            </button>
          </div>
        </div>
      </form>
    {/if}

    {#if node.children.length > 0 && isExpanded}
      <div class='explorer-tree-children' role='group'>
        {#each node.children as child (child.id)}
          {@render folderNode(child)}
        {/each}
      </div>
    {/if}
  </div>
{/snippet}

<div class='entity-explorer' id='entityExplorer'>
  <aside class='explorer-sidebar' aria-label={t('folders', 'Folders')}>
    <div class='explorer-mode-tabs' role='tablist'>
      <button
        type='button'
        role='tab'
        class='explorer-mode-tab'
        class:is-active={browseMode === 'folders'}
        aria-selected={browseMode === 'folders'}
        onclick={() => setBrowseMode('folders')}
      >
        <i class='fas fa-folder-tree fa-fw' aria-hidden='true'></i>
        <span>{t('folders', 'Folders')}</span>
      </button>
      <button
        type='button'
        role='tab'
        class='explorer-mode-tab'
        class:is-active={browseMode === 'categories'}
        aria-selected={browseMode === 'categories'}
        onclick={() => setBrowseMode('categories')}
      >
        <i class='fas fa-rectangle-list fa-fw' aria-hidden='true'></i>
        <span>{t('categories', 'Categories')}</span>
      </button>
      <button
        type='button'
        role='tab'
        class='explorer-mode-tab'
        class:is-active={browseMode === 'status'}
        aria-selected={browseMode === 'status'}
        onclick={() => setBrowseMode('status')}
      >
        <i class='fas fa-list-check fa-fw' aria-hidden='true'></i>
        <span>{t('status', 'Status')}</span>
      </button>
    </div>

    {#if browseMode === 'folders'}
      <div class='explorer-sidebar-toolbar'>
        <input
          type='search'
          class='form-control form-control-sm'
          bind:value={folderFilterText}
          placeholder={t('folder-filter-placeholder', 'Filter folders')}
          aria-label={t('folder-filter-placeholder', 'Filter folders')}
        />
        {#if !isAnon}
          <button
            type='button'
            class='btn btn-sm btn-primary explorer-add-root-btn'
            title={t('folder-new', 'New folder')}
            aria-label={t('folder-new', 'New folder')}
            onclick={() => startCreateFolder(null)}
          >
            <i class='fas fa-folder-plus fa-fw' aria-hidden='true'></i>
          </button>
        {/if}
      </div>

      {#if creatingParentId === null}
        <form class='explorer-create-form' onsubmit={submitCreateFolder}>
          <input
            type='text'
            class='form-control form-control-sm'
            bind:value={newFolderName}
            placeholder={t('folder-name-placeholder', 'Folder name')}
            aria-label={t('folder-name-placeholder', 'Folder name')}
            maxlength='255'
          />
          <div class='explorer-create-footer'>
            <div class='explorer-color-swatches'>
              {#each FOLDER_COLORS as hex (hex)}
                <button
                  type='button'
                  class='explorer-color-swatch'
                  class:is-selected={newFolderColor === hex}
                  style={`background-color: #${hex}`}
                  aria-label={`#${hex}`}
                  onclick={() => { newFolderColor = hex; }}
                ></button>
              {/each}
            </div>
            <div class='explorer-create-buttons'>
              <button type='submit' class='btn btn-sm btn-primary' disabled={isSavingFolder || newFolderName.trim() === ''}>
                {t('add', 'Add')}
              </button>
              <button type='button' class='btn btn-sm btn-ghost' onclick={cancelCreateFolder}>
                {t('cancel', 'Cancel')}
              </button>
            </div>
          </div>
        </form>
      {/if}

      <div class='explorer-tree' role='tree' aria-label={t('folders', 'Folders')}>
        <div
          class='explorer-tree-row explorer-root-row'
          class:is-selected={selectedFolderParam === ''}
          class:is-drop-target={dragOverTarget === 'root'}
          role='treeitem'
          tabindex='-1'
          aria-selected={selectedFolderParam === ''}
          ondragover={(event) => handleDragOver('root', event)}
          ondragleave={() => handleDragLeave('root')}
          ondrop={(event) => handleDrop(null, 'root', event)}
        >
          <button type='button' class='explorer-tree-label-btn' onclick={() => selectFolder('')}>
            <i class='fas fa-layer-group fa-fw explorer-folder-icon' aria-hidden='true'></i>
            <span class='explorer-tree-name'>{t('folder-all-entries', 'All entries')}</span>
          </button>
        </div>

        <div
          class='explorer-tree-row explorer-root-row'
          class:is-selected={isUnfiledSelected}
          class:is-drop-target={dragOverTarget === 'unfiled'}
          role='treeitem'
          tabindex='-1'
          aria-selected={isUnfiledSelected}
          ondragover={(event) => handleDragOver('unfiled', event)}
          ondragleave={() => handleDragLeave('unfiled')}
          ondrop={(event) => handleDrop(null, 'unfiled', event)}
        >
          <button type='button' class='explorer-tree-label-btn' onclick={() => selectFolder('unfiled')}>
            <i class='fas fa-inbox fa-fw explorer-folder-icon' aria-hidden='true'></i>
            <span class='explorer-tree-name'>{t('folder-unfiled', 'Unfiled')}</span>
          </button>
        </div>

        <div class='explorer-tree-divider'></div>

        {#if isLoadingFolders}
          <div class='explorer-empty-hint'>{t('loading', 'Loading...')}</div>
        {:else if folderTree.length === 0}
          <div class='explorer-empty-hint'>
            {folderFilterText.trim() !== ''
              ? t('folder-no-matches', 'No matching folders.')
              : t('folder-empty-hint', 'No folders yet. Create one to organize entries into directories.')}
          </div>
        {:else}
          {#each folderTree as node (node.id)}
            {@render folderNode(node)}
          {/each}
        {/if}
      </div>

      {#if !isAnon}
        <div class='explorer-drag-hint'>
          <i class='fas fa-hand-pointer fa-fw' aria-hidden='true'></i>
          <span>{t('folder-drag-hint', 'Drag entries or folders to organize')}</span>
        </div>
      {/if}
    {:else if browseMode === 'categories'}
      <div class='explorer-tree' role='tree' aria-label={t('categories', 'Categories')}>
        <div class='explorer-tree-row' class:is-selected={selectedCategoryParam === ''} role='treeitem' aria-selected={selectedCategoryParam === ''}>
          <button type='button' class='explorer-tree-label-btn' onclick={() => selectVirtualCategory('')}>
            <i class='fas fa-layer-group fa-fw explorer-folder-icon' aria-hidden='true'></i>
            <span class='explorer-tree-name'>{t('folder-all-entries', 'All entries')}</span>
          </button>
        </div>
        {#each categoryOptions as opt (opt.value)}
          <div class='explorer-tree-row' class:is-selected={selectedCategoryParam === opt.value} role='treeitem' aria-selected={selectedCategoryParam === opt.value}>
            <button type='button' class='explorer-tree-label-btn' onclick={() => selectVirtualCategory(opt.value)}>
              <i class='fas fa-folder fa-fw explorer-folder-icon' aria-hidden='true'></i>
              <span class='explorer-tree-name'>{opt.label}</span>
            </button>
          </div>
        {/each}
      </div>
    {:else}
      <div class='explorer-tree' role='tree' aria-label={t('status', 'Status')}>
        <div class='explorer-tree-row' class:is-selected={selectedStatusParam === ''} role='treeitem' aria-selected={selectedStatusParam === ''}>
          <button type='button' class='explorer-tree-label-btn' onclick={() => selectVirtualStatus('')}>
            <i class='fas fa-layer-group fa-fw explorer-folder-icon' aria-hidden='true'></i>
            <span class='explorer-tree-name'>{t('folder-all-entries', 'All entries')}</span>
          </button>
        </div>
        {#each statusOptions as opt (opt.value)}
          <div class='explorer-tree-row' class:is-selected={selectedStatusParam === opt.value} role='treeitem' aria-selected={selectedStatusParam === opt.value}>
            <button type='button' class='explorer-tree-label-btn' onclick={() => selectVirtualStatus(opt.value)}>
              <i class='fas fa-folder fa-fw explorer-folder-icon' aria-hidden='true'></i>
              <span class='explorer-tree-name'>{opt.label}</span>
            </button>
          </div>
        {/each}
      </div>
    {/if}
  </aside>

  <div class='explorer-content'>
    <div class='explorer-header'>
      <nav class='explorer-breadcrumb' aria-label={t('folders', 'Folders')}>
        <button
          type='button'
          class='explorer-crumb'
          class:is-current={selectedFolderParam === ''}
          onclick={() => selectFolder('')}
        >
          <i class={`fas ${entityType === 'items' ? 'fa-cubes-stacked' : 'fa-flask'} fa-fw`} aria-hidden='true'></i>
          <span>{entityType === 'items' ? t('team-switcher-resources', 'Resources') : t('team-switcher-experiments', 'Experiments')}</span>
        </button>

        {#if isUnfiledSelected}
          <i class='fas fa-chevron-right explorer-crumb-sep' aria-hidden='true'></i>
          <span class='explorer-crumb is-current'>{t('folder-unfiled', 'Unfiled')}</span>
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

        {#if !isAnon && !isUnfiledSelected}
          <button
            type='button'
            class='btn btn-sm btn-secondary'
            onclick={() => startCreateFolder(activeFolderId)}
          >
            <i class='fas fa-folder-plus fa-fw mr-1' aria-hidden='true'></i>
            {activeFolderId !== null ? t('folder-new-subfolder', 'New subfolder') : t('folder-new', 'New folder')}
          </button>
          <button
            type='button'
            class='btn btn-sm btn-primary'
            onclick={createEntryInCurrentFolder}
          >
            <i class='fas fa-plus fa-fw mr-1' aria-hidden='true'></i>
            {t('folder-new-entry-here', 'New entry here')}
          </button>
        {/if}
      </div>
    </div>

    {#if currentSubfolders.length > 0}
      <div class='explorer-subfolder-grid'>
        {#each currentSubfolders as sub (sub.id)}
          {@const cardDropKey = `card:${sub.id}`}
          <button
            type='button'
            class='explorer-subfolder-card'
            class:is-drop-target={dragOverTarget === cardDropKey}
            draggable={!isAnon}
            ondragstart={(event) => onFolderDragStart(sub, event)}
            ondragover={(event) => handleDragOver(cardDropKey, event)}
            ondragleave={() => handleDragLeave(cardDropKey)}
            ondrop={(event) => handleDrop(sub.id, cardDropKey, event)}
            onclick={() => selectFolder(String(sub.id))}
          >
            <i
              class='fas fa-folder fa-fw explorer-subfolder-card-icon'
              style={sub.color ? `color: #${sub.color}` : undefined}
              aria-hidden='true'
            ></i>
            <span class='explorer-subfolder-card-body'>
              <span class='explorer-subfolder-card-name'>{sub.name}</span>
              <span class='explorer-subfolder-card-meta'>
                {sub.totalCount}
                {sub.children.length > 0 ? ` · ${sub.children.length} ${t('folders', 'Folders').toLocaleLowerCase()}` : ''}
              </span>
            </span>
          </button>
        {/each}
      </div>
    {/if}

    <div class='explorer-list-wrap'>
      <EntityList
        {entityType}
        {limit}
        {order}
        {sort}
        {searchQuery}
        {queryPending}
        {selectedEntities}
        {currentUserId}
        {currentTeam}
        {isAnon}
        {onInitialLoadDone}
      />
    </div>
  </div>
</div>
