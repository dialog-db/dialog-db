(self) => {
  const rest = (self.getAttribute('path') ?? '').replace(/^\/+|\/+$/g, '');
  const tree = self._pages;
  if (!rest) return tree.byKey.get('/');
  const segments = rest.split('/');
  let found = null;
  for (let i = 1; i <= segments.length; i++) {
    const next = tree.byKey.get('/' + segments.slice(0, i).join('/'));
    if (!next) break;
    found = next;
  }
  return found ?? { key: '/' + rest, name: self.pageName(segments[segments.length - 1]), route: true, parent: null, kids: null, alone: true };
}
