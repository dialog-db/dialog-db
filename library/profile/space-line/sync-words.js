(self) => {
  if (self._local) return 'local only';
  const status = self.getAttribute('data-sync-status') ?? '';
  const words = { 'sync:idle': 'synced', 'sync:pending': 'synced', 'sync:paused': 'paused', 'sync:local': 'local only' };
  return words[status] ?? (status ? status.replace(/^sync:/, '') : 'local only');
}
