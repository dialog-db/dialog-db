(self, to, how = {}) => {
  const from = self._trail, deeper = to.length > from.length;
  self._trail = to;
  const list = self._bar.querySelector('#tonk-path-list');
  if (!list) return;
  list.innerHTML = `<div class="tonk-path-in"${how.keyboard ? '' : ` data-slide="${deeper ? 'in' : 'out'}"`}>${self.inside()}</div>`;
  list.scrollTop = 0;
  const next = deeper ? list.querySelector('.tonk-path-go[aria-current]') || list.querySelector('.tonk-path-go')
    : list.querySelector(`[data-into="${CSS.escape(from[from.length - 1].key)}"]`) || list.querySelector('.tonk-path-go');
  next?.focus({ preventScroll: true });
  next?.scrollIntoView({ block: 'nearest' });
}
