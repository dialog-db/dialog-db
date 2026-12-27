async (self, form) => {
  let reader;
  const error = self.querySelector('[data-space-remove-error]');
  const button = self.querySelector('[data-space-remove-submit]');
  const action = self.action();
  self.setAttribute('busy', '');
  form.setAttribute('aria-busy', 'true');
  if (error) error.textContent = '';
  if (button) {
    button.disabled = true;
    button.textContent = action === 'leave' ? 'leaving' : 'deleting';
  }
  try {
    await window.tonk.ready;
    if (!self.isConnected) return;
    const id = 'urn:uuid:' + Array.from(crypto.getRandomValues(new Uint32Array(4)), n => n.toString(16).padStart(8, '0')).join('');
    reader = window.tonk.subscribe({
      predicate: { with: {
        status: { the: 'xyz.tonk.space-removal/status', as: 'Text', cardinality: 'one' },
        detail: { the: 'xyz.tonk.space-removal/detail', as: 'Text', cardinality: 'one' },
      } },
      terms: { this: id, status: { '?': { name: 'status' } }, detail: { '?': { name: 'detail' } } },
    }).getReader();
    self.__reader = reader;
    const name = (self.dataset.spaceName ?? '').trim() || 'a space';
    self.closest('hub-discover')?.follow?.(id, 'space-removal', 'removed',
      [action === 'leave' ? 'left' : 'deleted', name]);
    await window.tonk.transact({ claims: [{ op: 'assert', application: {
      predicate: { kind: 'transient', concept: { with: {
        subject: { the: 'xyz.tonk.command.remove-space/subject', as: 'Entity' },
      } } },
      parameters: { this: id, subject: form.dataset.remove },
    } }] });
    while (self.isConnected) {
      const { value, done } = await reader.read();
      if (done) throw new Error('Removal status stream ended');
      const result = value.find(row => row.this === id)?.fields;
      if (result?.status === 'failed') {
        if (error) error.textContent = result.detail;
        return;
      }
      if (result?.status === 'removed') {
        self.querySelector('[data-space-remove-dialog]')?.close?.();
        return;
      }
    }
  } catch (failure) {
    if (error) error.textContent = "Couldn't confirm removal. Check your spaces before trying again.";
  } finally {
    if (reader) await reader.cancel().catch(() => {});
    if (self.__reader === reader) self.__reader = null;
    self.removeAttribute('busy');
    form.removeAttribute('aria-busy');
    if (button) {
      button.disabled = false;
      button.textContent = action === 'leave' ? 'leave space' : 'delete space';
    }
  }
}
