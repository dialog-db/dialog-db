(self) => {
  const form = self.querySelector('form[data-space-create-form]');
  const error = self.querySelector('[data-space-create-error]');
  if (self.hasAttribute('data-inline')) {
    // The new space row, under the line. Focus goes to its name,
    // except on a touch screen, where a keyboard would cover it.
    if (self.hasAttribute('busy') || !form) return;
    form.reset();
    if (error) error.textContent = '';
    form.elements.name.removeAttribute('aria-invalid');
    form.hidden = false;
    // It comes in, as a question does.
    form.classList.remove('hub-enter');
    void form.offsetWidth;
    form.classList.add('hub-enter');
    const touch = window.matchMedia?.('(pointer: coarse)')?.matches;
    requestAnimationFrame(() => (touch ? form.querySelector('[data-space-create-cancel]') : form.elements.name)?.focus());
    return;
  }
  if (self.hasAttribute('busy')) {
    self.querySelector('[data-space-create-dialog]')?.show?.();
    return;
  }
  form?.reset();
  if (self.hasAttribute('data-space-duplicate') && form?.elements?.name) {
    const source = self.closest('.hub-row')?.querySelector('.hub-name')?.textContent?.trim() || 'space';
    const names = new Set([...(self.closest('[data-spaces-sheet]')?.querySelectorAll('.hub-row .hub-name') ?? [])]
      .map(node => node.textContent.trim().toLowerCase()));
    const limit = form.elements.name.maxLength > 0 ? form.elements.name.maxLength : 100;
    const base = `Copy of ${source}`.slice(0, limit);
    let name = base, suffix = 2;
    while (names.has(name.toLowerCase())) {
      const ending = ` ${suffix++}`;
      name = base.slice(0, limit - ending.length) + ending;
    }
    form.elements.name.value = name;
    form.elements.name.removeAttribute('aria-invalid');
  }
  if (error) error.textContent = '';
  self.removeAttribute('busy');
  for (const control of self.querySelectorAll('[data-space-create-submit]')) {
    control.disabled = false;
  }
  self.querySelector('[data-space-create-dialog]')?.show?.();
  requestAnimationFrame(() => {
    const input = form?.elements?.name;
    input?.focus(); input?.select();
  });
}
