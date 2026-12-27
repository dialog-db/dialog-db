(self) => {
  const esc = self.esc.bind(self);
  const LEFT = '<svg class="tonk-path-ic" viewBox="0 0 10 10" aria-hidden="true"><path d="M6.25 2 3.25 5l3 3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>';
  const r = self.root(), trail = self._trail, down = trail[trail.length - 1];
  const onPath = (p) => self.trail(self._page).includes(p);
  if (!down) return `<nav aria-label="${esc(r.name)}"><ul class="tonk-path-rows">${r.rows.map((p) => self.row(p, r.mark && onPath(p))).join('')}</ul></nav>`;
  const up = trail.length > 1 ? trail[trail.length - 2].name : r.up;
  return `<button type="button" class="tonk-path-back" data-back data-k="back" aria-label="back to ${esc(up)}">${LEFT}<span>${esc(down.name)}</span></button><nav aria-label="pages in ${esc(down.name)}"><ul class="tonk-path-rows">${(down.kids ?? []).map((p) => self.row(p, onPath(p))).join('')}</ul></nav>`;
}
