(self) => {
  const query = (self._session.search || '').toLocaleLowerCase().trim();
  let visible = 0;
  for (const row of self.querySelectorAll('[data-member-row]')) {
    row.hidden = !row.dataset.memberRow.toLocaleLowerCase().includes(query);
    if (!row.hidden) visible++;
  }
  const empty = self.querySelector('[data-no-members]');
  if (empty) empty.hidden = visible > 0;
}
