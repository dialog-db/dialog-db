(self) => {
  const recent = self.closest('[data-spaces-sheet]')?.querySelector('[data-space-sort]')?.value === 'recent';
  const rows = [...self.querySelectorAll(':scope > .space-card')];
  const pinned = row => row.hasAttribute('data-pinned');
  const opened = row => Number(row.dataset.opened) || 0;
  const label = row => row.querySelector('.hub-name').textContent;
  self._names ??= new Intl.Collator(undefined, { sensitivity:'base', numeric:true });
  const sorted = rows.slice().sort((a,b) => pinned(b) - pinned(a) ||
    (recent && opened(b) - opened(a)) || self._names.compare(label(a), label(b)) ||
    a.dataset.spaceSubject.localeCompare(b.dataset.spaceSubject));
  const visible = sorted.filter(row => getComputedStyle(row).display !== 'none');
  const firstPin = visible.find(pinned);
  const firstOther = visible.find(row => !pinned(row));
  let next = null;
  for (const row of sorted.reverse()) {
    if (next && row.nextElementSibling !== next) {
      if (self.moveBefore) self.moveBefore(row, next);
      else {
        const focus = row.contains(document.activeElement) && document.activeElement;
        self.insertBefore(row, next);
        focus?.focus?.({ preventScroll:true });
      }
    }
    next = row;
    const group = row.querySelector('[data-space-group]');
    const heading = firstPin && (row === firstPin ? 'pinned' : row === firstOther ? 'other spaces' : '');
    group.hidden = !heading;
    if (heading && group.textContent !== heading) group.textContent = heading;
    const button = row.querySelector('[data-space-pin]');
    const verb = pinned(row) ? 'unpin space' : 'pin space';
    if (button.textContent !== verb) button.textContent = verb;
    const time = row.querySelector('[data-space-opened]');
    const timestamp = opened(row);
    const minutes = Math.max(0, Math.floor((Date.now() - timestamp) / 60000));
    const age = !recent ? '' : !timestamp ? 'never opened' : !minutes ? 'just now' :
      minutes < 60 ? minutes + ' min ago' : minutes < 1440 ? Math.floor(minutes/60) + ' h ago' :
      Math.floor(minutes/1440) + ' d ago';
    if (time.textContent !== age) time.textContent = age;
  }
}
