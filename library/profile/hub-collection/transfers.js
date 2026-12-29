async (self) => {
  const notice = self.closest('[data-spaces-sheet]')?.querySelector('[data-transferred]');
  const settings = document.querySelector('account-settings');
  if (!notice || !settings) return;
  const rows = [...self.querySelectorAll('.hub-row[data-space-subject]')];
  const linked = settings.dataset.linked === 'true' && !document.querySelector('tonk-display[model="xyz.tonk.account/linking"][data-state="ready"]');
  const key = linked ? JSON.stringify(rows.map(row => row.dataset.spaceSubject).sort()) : '';
  if (key === self._transferKey) return;
  self._transferKey = key;
  notice.hidden = true;
  if (!linked || !rows.length) return;
  const links = rows[0].querySelector('space-links');
  if (!links?.api) { self._transferKey = null; return; }
  const profile = await links.api('/api/profile').catch(() => null);
  if (!self.isConnected || self._transferKey !== key) return;
  const added = new Set(profile?.transferred || []);
  const names = rows.filter(row => added.has(row.dataset.spaceSubject) && getComputedStyle(row).display !== 'none')
    .map(row => row.querySelector('.hub-name').textContent);
  const receipt = JSON.stringify([...added].sort());
  if (!names.length || window.__tonkTransferSeen === receipt) return;
  notice.querySelector('p').textContent = 'Added to your account · ' + names.join(', ');
  notice.querySelector('button').onclick = () => { window.__tonkTransferSeen = receipt; notice.hidden = true; };
  notice.hidden = false;
}
