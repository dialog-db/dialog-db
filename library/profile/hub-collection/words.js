(self) => {
  const SYNC = { 'case:synced': ['synced', 'synced'], 'case:paused': ['paused', 'paused'], 'case:local': ['local', 'local only'] };
  for (const disc of self.querySelectorAll('.hub-disc[data-sync-case]')) {
    const [sync, label] = SYNC[disc.getAttribute('data-sync-case')] ?? SYNC['case:local'];
    if (disc.getAttribute('data-sync') !== sync) disc.setAttribute('data-sync', sync);
    if (disc.getAttribute('aria-label') !== label) {
      disc.setAttribute('aria-label', label);
      disc.setAttribute('title', label);
    }
  }
}
