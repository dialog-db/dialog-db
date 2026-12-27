(self, agents) => {
  self._agents = agents;
  self.querySelector('hub-collection')?.count?.();
  const list = document.querySelector('[data-contacts-list]');
  const index = document.querySelector('[data-agent-index]');
  const status = document.querySelector('[data-contacts-status]');
  if (!list || !index) return;
  index.closest('.agent-browser').hidden = agents.length === 0;
  if (status && !self._granting) status.textContent = agents.length ? '' : 'No hosted agents connected yet.';
  index.replaceChildren();
  if (!agents.some(a => a.key === self._selected)) self._selected = agents[0]?.key;
  const el = (tag, className, text, parent) => {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text) node.textContent = text;
    parent?.append(node);
    return node;
  };
  const date = seconds => {
    const at = new Date(seconds * 1000);
    return Number.isFinite(at.getTime()) ? at.toLocaleDateString(undefined, {day: 'numeric', month: 'short', year: 'numeric'}) : '';
  };
  list.textContent = '';
  const search = document.querySelector('[data-agent-search]').value.toLocaleLowerCase().trim();
  const filtered = agents.filter(agent => (agent.name || 'Unnamed agent').toLocaleLowerCase().includes(search));
  if (!filtered.some(a => a.key === self._selected)) self._selected = filtered[0]?.key;
  if (!filtered.length && search) el('p','hub-note','No matching agents.',index);
  for (const agent of filtered) {
    const name = agent.name || 'Unnamed agent';
    const pick = el('button','hub-btn',name,index);
    pick.type = 'button';
    pick.dataset.pickAgent = agent.key;
    pick.setAttribute('aria-pressed',String(agent.key === self._selected));
    el('span','hub-note',agent.spaces.length + (agent.spaces.length === 1 ? ' space' : ' spaces'),pick);
    if (agent.key !== self._selected) continue;
    const card = el('article','agent-detail','',list);
    card.dataset.agent = agent.did;
    const head = el('div','access-row','',card);
    el('strong','',name,head);
    const give = el('button','hub-btn hub-btn--main','Give access',head);
    give.type = 'button';
    give.dataset.giveAccess = agent.key;
    give.disabled = !!self._granting;
    if (self._granting === agent.key) {
      give.textContent = 'Granting access…';
      give.setAttribute('aria-busy','true');
    }
    const home = el('a','hub-note','Open agent space',card);
    home.href = '/space/' + agent.key;
    const spaces = el('div','hub-directory','',card);
    if (!agent.spaces.length) el('p','hub-note','No shared spaces.',spaces);
    for (const space of agent.spaces ?? []) {
      const row = el('div', 'access-row', '', spaces);
      const link = el('a', 'agent-space-name', space.name || space.subject, row);
      link.href = `/space/${space.subject}`;
      const access = space.access === 'share' ? 'Read, write and share' : space.access === 'write' ? 'Read and write' : 'Read';
      const via = space.viaLink ? ' · from a passlink' : '';
      el('span', 'contact-access', (space.expiresAt ? `${access} · until ${date(space.expiresAt)}` : access) + via, row);
      // A removal under way or failed, as the worker reports it: the
      // grant stays listed until the access service acknowledges it.
      const state = space.removal?.state;
      const label = state === 'pending' ? 'waiting for passkey…'
        : state === 'working' ? 'revoking…'
        : state === 'failed' ? 'retry revoke' : 'revoke';
      const revoke = el('button', 'hub-btn hub-danger', label, row);
      revoke.type = 'button';
      // Waiting for the passkey stays pressable: a dismissed prompt
      // is not reported back, and asking again is harmless.
      revoke.disabled = state === 'working';
      revoke.dataset.agentRevoke = agent.key;
      revoke.dataset.agentSpace = space.subject;
      if (space.viaLink) revoke.dataset.agentLink = 'true';
      revoke.setAttribute('aria-label', `revoke ${name}’s access to ${space.name || space.subject}`);
      if (state === 'failed' && status && !status.textContent)
        status.textContent = `Removing ${name}’s access to ${space.name || 'a space'} did not finish, so it is still listed: ${space.removal.reason}`;
    }
  }
}
