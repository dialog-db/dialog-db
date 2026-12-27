(self) => {
  const page = self._page;
  if (self._open === 'more') return { name: 'on the way here', up: 'the way here', rows: self.trail(page).slice(0, -1), mark: false };
  if (self._open === 'kids') return { name: `pages in ${page.name}`, up: page.name, rows: page.kids ?? [], mark: false };
  const p = self._pages.byKey.get(self._open) ?? page;
  const name = p.parent ? p.parent.name : self.spaceName();
  return { name: `pages in ${name}`, up: name, rows: self.siblings(p), mark: true };
}
