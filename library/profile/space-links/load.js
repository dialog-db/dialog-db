async (self) => {
  const subject = self.dataset.space;
  if (!subject || self._loading) return;
  self._loading = true;
  const base = `/api/repository/${encodeURIComponent(subject)}`;
  const field = (the, as, optional) => ({ the, as, cardinality: 'one', ...(optional ? { optional: true } : {}) });
  try {
    const query = (fields) => self.api(`${base}/branch/main/query`, { predicate: { with: fields },
    terms: Object.fromEntries(['this', ...Object.keys(fields)].map(name => [name, { '?': { name } }])) });
  const [role, views] = await Promise.all([self.api(`${base}/invite`).catch(() => undefined),
    Promise.all([query({ path: field('xyz.tonk.route/path', 'Text'), concept: field('xyz.tonk.route/concept', 'Entity') }),
      query({ derives: { the: 'dialog.rule/derives', as: 'Entity', cardinality: 'many' } })]).then(([routes, rules]) => self.views(routes, rules)).catch(() => null)]);
  self._shareRole = role;
  self._views = views;
  if (self._linkKind === 'pass' && !role) self._linkKind = 'view';
  const [invites, members, connections] = await Promise.all([
      self.api(`${base}/invites`),
      self.api(`${base}/branch/main/query`, {
        predicate: { with: {
          member: field('xyz.tonk.membership/member', 'Entity'),
          name: field('xyz.tonk.membership/name', 'Text', true),
          invitation: field('xyz.tonk.membership/invitation', 'Entity', true),
        } },
        terms: Object.fromEntries(['this', 'member', 'name', 'invitation'].map((name) => [name, { '?': { name } }])),
      }).catch(() => null),
      self.api('/api/account/connections').catch(() => []),
    ]);
    self._rows = self.rows(subject, invites ?? [], members, connections ?? []);
    self._failed = false;
  } catch (_) {
    self._rows = [];
    self._failed = true;
  } finally {
    self._loading = false;
  }
  self.render();
}
