async (self) => {
  const repo = self.getAttribute('repo'), branch = self.getAttribute('branch') || 'main';
  if (!repo) return;
  const ask = Symbol();
  clearTimeout(self._retryAccess);
  self._asked = ask;
  const field = (the, as) => ({ the, as, cardinality: 'one' });
  const base = `/api/repository/${encodeURIComponent(repo)}`;
  const [routes, role] = await Promise.all([
    self.api(`${base}/branch/${encodeURIComponent(branch)}/query`, {
      predicate: { with: { path: field('xyz.tonk.route/path', 'Text') } },
      terms: { this: { '?': { name: 'this' } }, path: { '?': { name: 'path' } } },
    }).catch((error) => { console.warn('Could not read the space’s pages', error); return null; }),
    self.api(`${base}/invite`).catch(() => undefined),
  ]);
  self.upstream();
  if (self._asked !== ask || !self.isConnected) return;
  if (routes) self._pages = self.pages((routes.rows ?? routes).map((row) => row.fields?.path));
  self._role = role;
  // A public visitor mounts the line before the worker has joined
  // the space. Retry the absent repository, never label a failed
  // read as a read-only grant. A successful null means read-only.
  if (role === undefined && (self._retries ?? 0) < 6) {
    const delay = 250 * 2 ** (self._retries ?? 0);
    self._retries = (self._retries ?? 0) + 1;
    self._retryAccess = setTimeout(() => {
      if (self._asked === ask && self.isConnected) return self.load();
    }, delay);
  } else if (role !== undefined) self._retries = 0;
  if (!self._open) self.paint();
}
