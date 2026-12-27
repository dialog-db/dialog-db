async (self, form, name, was) => {
  let reader;
  const error = form.querySelector('[data-profile-rename-error]');
  try {
    await window.tonk.ready;
    if (!self.isConnected) return;
    const id = 'urn:uuid:' + Array.from(crypto.getRandomValues(new Uint32Array(4)), n => n.toString(16).padStart(8, '0')).join('');
    reader = window.tonk.subscribe({
      predicate: { with: {
        status: { the: 'xyz.tonk.profile-rename/status', as: 'Text', cardinality: 'one' },
        detail: { the: 'xyz.tonk.profile-rename/detail', as: 'Text', cardinality: 'one' },
      } },
      terms: { this: id, status: { '?': { name: 'status' } }, detail: { '?': { name: 'detail' } } },
    }).getReader();
    self._nameReader = reader;
    await window.tonk.transact({ claims: [{ op: 'assert', application: {
      predicate: { kind: 'transient', concept: { with: {
        name: { the: 'xyz.tonk.command.profile-rename/name', as: 'Text' },
      } } },
      parameters: { this: id, name },
    } }] });
    while (self.isConnected) {
      const { value, done } = await reader.read();
      if (done) throw new Error('Rename status stream ended');
      const result = value.find(row => row.this === id)?.fields;
      if (result?.status === 'failed') {
        if (error) error.textContent = result.detail;
        return;
      }
      if (result?.status === 'renamed') {
        form.elements.name.dataset.was = name;
        self.receipt(['changed your name to', name]);
        return;
      }
    }
  } catch (failure) {
    if (error) error.textContent = `Couldn’t save your name, so it’s still ${was || 'what it was'}. Check your connection and try again.`;
  } finally {
    if (reader) await reader.cancel().catch(() => {});
    if (self._nameReader === reader) self._nameReader = null;
    form.removeAttribute('aria-busy');
  }
}
