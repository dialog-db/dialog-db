async (self, form) => {
  let reader;
  const error = self.querySelector('[data-space-create-error]');
  const record = { name: form.elements.name.value,
    description: form.elements.description?.value ?? '', open: form.elements.open.value };
  // A form that carries a seed (the /seed page's) creates the space
  // from those definitions; every other form leaves it out.
  const seed = form.elements.seed?.value?.trim();
  if (seed) record.seed = seed;
  const template = form.elements.template?.value?.trim();
  if (template) record.template = template;
  const copyFrom = form.elements.copyFrom?.value;
  if (copyFrom) record['copy-from'] = copyFrom;
  try {
    await window.tonk.ready;
    if (!self.isConnected) return;
    // The Hub lives in an opaque-origin guest. Resolve bundled seeds
    // against the host's origin, never the guest's about:srcdoc URL.
    if (seed?.startsWith('/')) {
      record.seed = new URL(seed, window.tonk.context.origin).href;
    }
    const id = 'urn:uuid:' + Array.from(crypto.getRandomValues(new Uint32Array(4)), n => n.toString(16).padStart(8, '0')).join('');
    reader = window.tonk.subscribe({
      predicate: { with: {
        status: { the: 'xyz.tonk.space-creation/status', as: 'Text', cardinality: 'one' },
        detail: { the: 'xyz.tonk.space-creation/detail', as: 'Text', cardinality: 'one' },
      } },
      terms: { this: id, status: { '?': { name: 'status' } }, detail: { '?': { name: 'detail' } } },
    }).getReader();
    self.__reader = reader;
    await window.tonk.invoke(':space/create', record, { this: id });
    while (self.isConnected) {
      const { value, done } = await reader.read();
      if (done) throw new Error('Creation status stream ended');
      const result = value.find(row => row.this === id)?.fields;
      if (result?.status === 'failed') {
        // In the hub's words; what was typed stays.
        if (error) error.textContent = self.hasAttribute('data-inline')
          ? `Couldn’t make ${record.name}. Check your connection and try again.`
          : result.detail;
        return;
      }
      if (result?.status === 'created') {
        if (self.hasAttribute('data-inline') || self.hasAttribute('data-space-duplicate')) {
          if (self.hasAttribute('data-inline')) form.hidden = true;
          else self.querySelector('[data-space-create-dialog]')?.close?.();
          self.made(result.detail);
          return;
        }
        self.querySelector('[data-space-create-dialog]')?.close?.();
        window.tonk.navigate(result.detail);
        return;
      }
    }
  } catch (failure) {
    if (error) error.textContent = self.hasAttribute('data-inline')
      ? `Couldn’t make ${record.name}. Check your connection and try again.`
      : "Couldn't confirm creation. Check your spaces before trying again.";
  } finally {
    if (reader) await reader.cancel().catch(() => {});
    if (self.__reader === reader) self.__reader = null;
    self.removeAttribute('busy');
    for (const done of self.__waits ?? []) done();
    self.__waits = null;
    for (const control of self.querySelectorAll('[data-space-create-submit]')) control.disabled = false;
  }
}
