/**
 * @author Riko / Custom eLabFTW Fork
 * @copyright 2026
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import { mount } from 'svelte';
import SecurityAuditPanel from './components/SecurityAuditPanel.svelte';

const container = document.getElementById('security-audit-panel');
if (container && container.dataset.mounted !== 'true') {
  container.dataset.mounted = 'true';
  mount(SecurityAuditPanel, {
    target: container,
  });
}
