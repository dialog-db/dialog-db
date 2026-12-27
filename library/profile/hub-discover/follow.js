async (self, id, outcome, success, words) => {
  let reader;
  const timer = setTimeout(() => reader?.cancel().catch(() => {}), 120000);
  try {
    reader = window.tonk.subscribe({
      predicate: { with: {
        status: { the: `xyz.tonk.${outcome}/status`, as: 'Text', cardinality: 'one' },
      } },
      terms: { this: id, status: { '?': { name: 'status' } } },
    }).getReader();
    while (self.isConnected) {
      const { value, done } = await reader.read();
      if (done) return;
      const status = value.find(row => row.this === id)?.fields?.status;
      if (status === success) { self.receipt(words); return; }
      if (status === 'failed') return;
    }
  } catch (_) {
    /* The row says what failed; a receipt only follows a change. */
  } finally {
    clearTimeout(timer);
    await reader?.cancel().catch(() => {});
  }
}
