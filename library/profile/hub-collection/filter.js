(self) => {
  const sheet = self.closest('[data-spaces-sheet]');
  if (!sheet) return;
  const query = sheet.querySelector('[data-space-search]')?.value.trim().toLocaleLowerCase() || '';
  let matches = 0;
  for (const row of self.querySelectorAll('.space-card')) {
    const show = !query || row.querySelector('.hub-name').textContent.toLocaleLowerCase().includes(query);
    if (row.hidden === show) row.hidden = !show;
    if (show && !row.hasAttribute('data-agent-home')) matches++;
  }
  const empty = sheet.querySelector('[data-no-spaces]');
  if (empty) empty.hidden = !query || matches > 0;
}
