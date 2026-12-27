(self) => {
  // A branch with no upstream syncs nowhere, whatever the status
  // says: its disc is hollow, as in-agent draws "local only".
  const state = self._local ? 'local' : self.getAttribute('state');
  const shape = state === 'synced' ? '' : state === 'paused' ? 'paused' : 'hollow';
  const words = self.esc(self.syncWords());
  return `<span class="tonk-disc"${shape ? ` data-state="${shape}"` : ''} role="img" aria-label="${words}" title="${words}"></span>`;
}
