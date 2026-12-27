async (self, listed, attempt = 0) => {
  const list = self.querySelector('ul[data-agent-spaces]');
  const request = self.agentRequest();
  if (!list || !request) return;
  if (!listed) {
    try { listed = (await self.api(`/api/agent/request/${encodeURIComponent(request)}`))?.spaces; } catch { listed = null; }
  }
  if (!self.isConnected || self.agentRequest() !== request || self._agentAsked === request) return;
  if (!listed?.length && attempt < 60) {
    setTimeout(() => {
      if (self.isConnected && self.agentRequest() === request && self._agentAsked !== request) {
        self.agentSpaces(null, attempt + 1);
      }
    }, 2000);
  }
  const rows = (listed ?? []).map(({ key, name, synced }) => ({ key, label: name || key, synced: !!synced }));
  const shareHelp = self.querySelector('[data-agent-share-help]');
  if (shareHelp) shareHelp.hidden = !rows.some(row => row.synced);
  rows.sort((a, b) => a.label.localeCompare(b.label));
  const chosen = new Map([...list.querySelectorAll('[data-key]')].map((row) => [row.dataset.key, row.querySelector('input:checked')?.dataset.access]));
  list.replaceChildren();
  if (!rows.length) {
    const empty = document.createElement('li');
    empty.className = 'fabb-note fabb-reach-message';
    empty.textContent = Array.isArray(listed) ? 'You have no spaces to share yet.' : 'Your spaces could not be loaded.';
    list.append(empty);
  }
  for (const row of rows) {
    const line = document.createElement('li');
    line.dataset.key = row.key;
    line.dataset.testid = `space-access-${row.key}`;
    const disc = document.createElement('span');
    disc.className = 'fabb-disc';
    disc.setAttribute('role', 'img');
    disc.setAttribute('aria-label', row.synced ? 'synced' : 'local only');
    const name = document.createElement('span');
    name.className = 'fabb-reach-name';
    name.textContent = row.label;
    line.append(disc, name);
    if (row.synced) {
      const group = document.createElement('div');
      group.className = 'fabb-roles';
      group.setAttribute('role', 'radiogroup');
      group.setAttribute('aria-label', row.label);
      const current = chosen.get(row.key) ?? 'none';
      for (const access of ['none', 'read', 'write', 'share']) {
        const label = document.createElement('label');
        const radio = document.createElement('input');
        radio.type = 'radio';
        radio.name = `space-access-${row.key}`;
        radio.dataset.access = access;
        radio.checked = access === current;
        label.append(radio, access);
        group.append(label);
      }
      line.append(group);
    } else {
      disc.dataset.state = 'hollow';
      const state = document.createElement('span');
      state.className = 'fabb-reach-state';
      state.textContent = 'local only';
      const why = document.createElement('p');
      why.className = 'fabb-reach-why';
      why.textContent = 'Sync it in the Tonk app to share it with an agent.';
      line.append(state, why);
    }
    list.append(line);
  }
  self.agentCount();
}
