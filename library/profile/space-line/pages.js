(self, paths) => {
  const home = { key: '/', name: 'Home', route: true, parent: null, kids: null };
  const byKey = new Map([['/', home]]);
  const top = [];
  const node = (key, segment, parent) => {
    let found = byKey.get(key);
    if (!found) {
      found = { key, name: self.pageName(segment), route: false, parent, kids: null };
      byKey.set(key, found);
      if (parent) (parent.kids ??= []).push(found); else top.push(found);
    }
    return found;
  };
  for (const path of paths) {
    if (typeof path !== 'string' || !path.startsWith('/') || path === '/') continue;
    if (/[{}*?#\\\x00-\x1f]/.test(path)) continue;
    const segments = path.slice(1).split('/');
    if (segments.some((s) => !s || s === '.' || s === '..')) continue;
    let parent = null;
    segments.forEach((segment, i) => {
      parent = node('/' + segments.slice(0, i + 1).join('/'), segment, parent);
    });
    parent.route = true;
  }
  const byName = (a, b) => a.name.localeCompare(b.name);
  for (const found of byKey.values()) found.kids?.sort(byName);
  top.sort(byName);
  return { byKey, top: [home, ...top] };
}
