(self, open) => {
  if (open && self._session?.subject === self.dataset.space) return;
  self._session = null;
  self._switch = false;
  self._busy = false;
  self.replaceChildren();
  if (!open || !self.dataset.space) return;
  const links = self.closest('.hub-row').querySelector('space-links');
  // The two elements can upgrade in either order on first paint.
  // space-links resumes an open row when its methods are installed.
  if (!links?.api || !links.esc) {
    self.innerHTML = '<p class="hub-note" role="status">Loading…</p>';
    return;
  }
  const subject = self.dataset.space;
  const base = '/api/repository/' + encodeURIComponent(subject);
  const api = (path, body) => links.api(path, body);
  const query = (fields, constants = {}) => api(base + '/branch/main/query', {
    predicate: { with: Object.fromEntries(Object.entries(fields).map(([name, [the, as, optional]]) =>
      [name, { the, as, cardinality: 'one', ...(optional ? { optional: true } : {}) }])) },
    terms: { ...Object.fromEntries(['this', ...Object.keys(fields)].map(name => [name, { '?': { name } }])), ...constants }
  });
  self._session = { links, subject, api, query,
    remote: async () => {
      const info = await api(base);
      const branch = (info.body ?? info).branch?.main;
      if (!branch) throw new Error('No main branch');
      return !!branch.upstream;
    },
    published: async () => (await query({ kind: ['xyz.tonk.invitation-execution/kind', 'Text'] }, { kind: 'public' })).length > 0,
    invitation: async () => (await query({
      receipt: ['xyz.tonk.agent-handoff/receipt', 'Text', true],
      mode: ['xyz.tonk.agent-handoff/mode', 'Text', true],
      status: ['xyz.tonk.agent-handoff/status', 'Text'], link: ['xyz.tonk.agent-handoff/link', 'Text']
    }, { this: subject }))[0]?.fields,
    role: () => api(base + '/invite')
  };
  self.innerHTML = '<p class="hub-note" role="status">Loading…</p>';
  self.act('refresh');
}
