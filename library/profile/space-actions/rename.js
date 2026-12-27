async (self, form, name) => {
  let reader;
  const error = self.querySelector('[data-space-rename-error]');
  try {
    await window.tonk.ready;
    if (!self.isConnected) return;
    const id = 'urn:uuid:' + Array.from(crypto.getRandomValues(new Uint32Array(4)), n => n.toString(16).padStart(8, '0')).join('');
    reader = window.tonk.subscribe({
      predicate: { with: {
        status: { the: 'xyz.tonk.repository-rename/status', as: 'Text', cardinality: 'one' },
        detail: { the: 'xyz.tonk.repository-rename/detail', as: 'Text', cardinality: 'one' },
      } },
      terms: { this: id, status: { '?': { name: 'status' } }, detail: { '?': { name: 'detail' } } },
    }).getReader();
    self.__renameReader = reader;
    // The row's name, as drawn: the input's default is the template.
    const before = (self.closest('.hub-row')?.querySelector('.hub-name')?.textContent ?? '').trim();
    self.closest('hub-discover')?.follow?.(id, 'repository-rename', 'renamed',
      before ? ['renamed', before, 'to', name] : ['named a space', name]);
    await window.tonk.transact({ claims: [{ op: 'assert', application: {
      predicate: { kind: 'transient', concept: { with: {
        name: { the: 'xyz.tonk.command.rename-repository/name', as: 'Text' },
        space: { the: 'xyz.tonk.rename-repository/space', as: 'Entity' },
      } } },
      parameters: { this: id, name, space: form.dataset.space },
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
        form.elements.name.defaultValue = name;
        self.querySelector('[data-space-rename-dialog]')?.close?.();
        return;
      }
    }
  } catch (failure) {
    if (error) error.textContent = "Couldn't confirm the rename. Check the space's name before trying again.";
  } finally {
    if (reader) await reader.cancel().catch(() => {});
    if (self.__renameReader === reader) self.__renameReader = null;
    self.removeAttribute('busy');
    const submit = self.querySelector('[data-space-rename-submit]');
    if (submit) submit.disabled = false;
  }
}
