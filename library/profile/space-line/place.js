(self) => {
  const bar = self._bar;
  const list = bar?.querySelector('#tonk-path-list');
  const from = list && bar.querySelector(`[data-open="${CSS.escape(self._open ?? '')}"]`);
  if (!list || !from) return;
  const box = bar.getBoundingClientRect(), x = from.getBoundingClientRect().left - box.left - 8;
  list.style.left = `${Math.max(8, Math.min(x, box.width - list.offsetWidth - 8))}px`;
  list.style.transformOrigin = `${Math.max(0, x - parseFloat(list.style.left) + 16)}px 100%`;
}
