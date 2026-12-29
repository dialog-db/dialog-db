(self, routes, rules) => {
  const paths = new Map([['/', 'Home']]);
  const add = (path, label) => {
    if (!path.startsWith('/') || /[{}?#%\\\x00-\x1f]/.test(path)) return;
    const parts = path.slice(1).split('/');
    if (parts.some(part => !part || part === '.' || part === '..')) return;
    paths.set('/' + parts.map(encodeURIComponent).join('/'), label);
  };
  for (const { fields } of routes) {
    const path = fields.path;
    add(path, path.slice(1));
  }
  // A concept has a page when a rule derives its view `directory`:
  // `on:xyz.tonk.table.view/directory` is that of `xyz.tonk/table`.
  if (routes.some(row => row.fields.path === '/{*model}' && row.fields.concept === 'xyz.tonk.directory/route')) {
    for (const row of rules) {
      const [, domain, name] = /^on:(.+)\.([^.\/]+)\.view\/directory$/.exec(row.fields.derives) ?? [];
      if (name) add('/' + domain + '/' + name, (domain + '/' + name).replace(/^xyz\.tonk[.\/]/, ''));
    }
  }
  return [...paths].map(([path, name]) => ({ path, name }));
}
