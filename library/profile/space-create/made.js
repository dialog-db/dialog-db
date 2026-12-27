async (self, detail) => {
  const subject = String(detail ?? '').match(/did:key:[A-Za-z0-9]+/)?.[0];
  const sheet = self.closest('[data-spaces-sheet]');
  if (!subject || !sheet) return;
  let row;
  for (let tries = 0; tries < 100 && !row; tries++) {
    row = sheet.querySelector(`.hub-row[data-space-subject="${subject}"]`);
    if (!row) await new Promise((resolve) => setTimeout(resolve, 100));
  }
  if (!row) return;
  const search = sheet.querySelector('[data-space-search]');
  if (search) search.value = '';
  const collection = row.closest('hub-collection');
  collection?.filter?.();
  collection?.unfold?.(row, true);
  row.querySelector('.hub-toggle')?.focus({ preventScroll: true });
  row.scrollIntoView?.({ block: 'nearest' });
}
