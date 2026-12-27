(self, event) => {
  const items = [...self._bar.querySelectorAll('#tonk-path-list .tonk-path-back, #tonk-path-list .tonk-path-go')];
  const i = items.indexOf(document.activeElement);
  const fold = (s) => s.normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().trim();
  let next = null;
  if (event.key === 'ArrowDown') next = items[i < 0 ? 0 : (i + 1) % items.length];
  else if (event.key === 'ArrowUp') next = items[i < 0 ? items.length - 1 : (i - 1 + items.length) % items.length];
  else if (event.key === 'Home') next = items[0];
  else if (event.key === 'End') next = items[items.length - 1];
  else if (event.key.length === 1 && /\S/.test(event.key) && !event.metaKey && !event.ctrlKey && !event.altKey) {
    const now = performance.now();
    self._typed = now - (self._typedAt ?? 0) > 1000 ? event.key : (self._typed ?? '') + event.key;
    self._typedAt = now;
    const typed = fold(/^(.)\1+$/.test(self._typed) ? self._typed[0] : self._typed);
    next = items.slice(i + 1).concat(items.slice(0, i + 1)).find((item) => fold(item.textContent).startsWith(typed));
  }
  if (next) { event.preventDefault(); next.focus(); }
}
