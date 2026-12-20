/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import { ApiC } from './api';
import { Model } from './interfaces';

const form = document.getElementById('teamHubEditForm') as HTMLFormElement | null;
if (form) {
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const submitBtn = form.querySelector<HTMLButtonElement>('button[type="submit"]');
    const descField = form.elements.namedItem('description') as HTMLTextAreaElement | null;
    const annField = form.elements.namedItem('announcement') as HTMLInputElement | null;
    if (!descField || !annField) {
      return;
    }

    if (submitBtn) {
      submitBtn.disabled = true;
    }

    try {
      await ApiC.patch(`${Model.Team}/current`, {
        description: descField.value.trim(),
        announcement: annField.value.trim(),
      });
      window.location.reload();
    } finally {
      if (submitBtn) {
        submitBtn.disabled = false;
      }
    }
  });
}
