(self, groups) => {
  const list = self.querySelector('[data-connections-list]');
  if (!list) return;
  list.textContent = '';
  for (const group of groups) {
    if (group.requestId || !group.confirmed || ['revoked', 'expired'].includes(group.status)) continue;
    list.append(self.connectionRecord(group));
  }
  // With none, the note says how one connects.
  const note = self.querySelector('[data-connections-note]');
  const text = list.children.length
    ? 'Each link gives a tool access to one space. Removing it revokes access for every installation using that link.'
    : 'No tools connected through a tool link. Use Connect a tool in a space’s Sharing tab to give the Tonk CLI access to that space.';
  if (note && note.textContent !== text) note.textContent = text;
}
