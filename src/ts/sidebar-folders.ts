/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import { mount } from 'svelte';
import { core } from './core';
import SidebarFolderTree from './components/SidebarFolderTree.svelte';

document.querySelectorAll<HTMLElement>('[data-sidebar-folders]').forEach(container => {
  if (container.dataset.mounted === 'true') {
    return;
  }
  const type = container.dataset.sidebarFolders === 'items' ? 'items' : 'experiments';
  const page = container.dataset.page ?? (type === 'items' ? 'database.php' : 'experiments.php');
  container.dataset.mounted = 'true';

  mount(SidebarFolderTree, {
    target: container,
    props: {
      entityType: type,
      page,
      currentUserId: core.isAnon ? 0 : core.currentUserid,
      currentTeam: core.currentTeam,
      isAnon: core.isAnon,
    },
  });
});
