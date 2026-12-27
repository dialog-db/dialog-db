(self, name) => {
  if (name !== 'data-space' || !self.isConnected) return;
  if (self._watch && self._watch.subject !== self.dataset.space) self.stopWatching();
  if (self.closest('.hub-row')?.hasAttribute('data-open')) self.expandRow(true);
}
