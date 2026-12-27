(self, routes, directories) => {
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
  if (routes.some(row => row.fields.path === '/{*model}' && row.fields.concept === 'tonk:directory/route')) {
    for (const row of directories) {
      const model = row.this;
      if (model.startsWith('tonk:') && model !== 'tonk:_') {
        const name = model.slice(5);
        add('/' + model, name);
      }
    }
  }
  return [...paths].map(([path, name]) => ({ path, name }));
}
