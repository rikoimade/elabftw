/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import { mount } from 'svelte';
import { core } from './core';
import TeamSwitcherPane from './components/TeamSwitcherPane.svelte';

export interface SwitchableTeam {
  id: number;
  name: string;
  orgid: string | null;
  is_admin: number;
  is_owner: number;
  is_archived: number;
  is_restricted: number;
}

const mountEl = document.getElementById('sidebar-teams-mount');
if (mountEl && !core.isAnon) {
  let teams: SwitchableTeam[] = [];
  try {
    const parsed: unknown = JSON.parse(mountEl.dataset.teams ?? '[]');
    if (Array.isArray(parsed)) {
      teams = parsed as SwitchableTeam[];
    }
  } catch {
    teams = [];
  }

  mount(TeamSwitcherPane, {
    target: mountEl,
    props: {
      teams,
      currentTeamId: core.currentTeam,
      userId: core.currentUserid,
      canSwitch: mountEl.dataset.canSwitch !== 'false',
    },
  });
}
