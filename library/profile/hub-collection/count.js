(self) => {
  const sheet = self.closest('[data-spaces-sheet]');
  self.arrange();
  const homes = new Set(self.closest('hub-discover')?._agents?.flatMap(agent => [agent.key, agent.did]));
  for (const row of self.querySelectorAll('.space-card')) {
    row.toggleAttribute('data-agent-home', homes.has(row.dataset.spaceSubject));
  }
  const slot = sheet?.querySelector('[data-space-count]');
  // Only a list that answered has a count; loading says so, and a
  // list that didn't load says no number (`hub-discover` list).
  if (!slot || sheet.dataset.list !== 'ready') return;
  const rows = [...self.querySelectorAll('.hub-row[data-space-subject]')]
    .filter(row => !row.hasAttribute('data-agent-home'));
  self.filter();
  const count = String(rows.length);
  sheet.toggleAttribute('data-empty', rows.length === 0);
  sheet.querySelector('[data-space-sort]').disabled = rows.length < 2 || sheet.hasAttribute('data-sorting');
  sheet.querySelector('[data-space-search]').disabled = !rows.length && !sheet.querySelector('[data-space-search]').value;
  if (slot.textContent !== count) slot.textContent = count;
}
