async (self, subject, links) => {
  // One stream per row. Folding discards the bearer immediately,
  // while copied receipt ids stay pending until the row unmounts.
  if (self._watch) return;
  const watch = {subject, pending: new Set(), seen: new Set()};
  try {
    watch.reader = window.tonk.subscribe({
      predicate: { with: { status: { the: 'xyz.tonk.agent-connection/status', as: 'Text', cardinality: 'one' } } },
      terms: { this: { '?': { name: 'this' } }, status: 'Agent connection confirmed' }
    }, { with: 'main@' + subject }).getReader();
    self._watch = watch;
    let first = true;
    while (self._watch === watch) {
      const {done, value} = await watch.reader.read();
      if (done || self._watch !== watch) return;
      for (const row of value) {
        if (watch.seen.has(row.this)) continue;
        watch.seen.add(row.this);
        if (watch.pending.delete(row.this) && !first) {
          links.hub()?.receipt?.(['agent connected to', self.dataset.name || 'this space']);
          links.load();
        }
      }
      first = false;
    }
  } catch (_) {
    // A disconnected receipt stream doesn't invalidate the invitation.
  } finally {
    if (self._watch === watch) self.stopWatching();
  }
}
