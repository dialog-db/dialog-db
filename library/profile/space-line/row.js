(self, p, mark) => {
  const esc = self.esc.bind(self);
  const RIGHT = '<svg class="tonk-path-ic" viewBox="0 0 10 10" aria-hidden="true"><path d="M3.75 2 6.75 5l-3 3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>';
  const current = p === self._page ? ' aria-current="page"' : mark ? ' aria-current="true"' : '';
  // A page that is not a place of its own opens its subpages instead.
  const go = p.route ? '' : ` data-into="${esc(p.key)}"`;
  const into = p.kids?.length && p.route ? `<button type="button" class="tonk-path-into" data-into="${esc(p.key)}" data-k="i-${esc(p.key)}" aria-label="pages in ${esc(p.name)}">${RIGHT}</button>` : '';
  return `<li class="tonk-path-row"><a class="tonk-path-go" href="${esc(self.href(p))}" data-k="p-${esc(p.key)}"${go}${current}>${esc(p.name)}</a>${into}</li>`;
}
