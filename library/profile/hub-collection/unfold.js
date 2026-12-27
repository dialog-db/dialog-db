(self, row, open, still) => {
  const page = self.closest('.tonk-hub');
  // a keyboard press lands at once: nothing moves under someone going fast
  if (still && page) {
    page.setAttribute('data-still', '');
    requestAnimationFrame(() => requestAnimationFrame(() => page.removeAttribute('data-still')));
  }
  for (const other of self.querySelectorAll('.hub-row[data-open]')) {
    if (other !== row) self.fold(other, false);
  }
  self.fold(row, open);
  self._open = open ? row.dataset.spaceSubject : null;
}
