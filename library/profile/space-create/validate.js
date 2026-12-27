(self, event) => {
  const form = event.target;
  if (!form?.matches?.('form[data-space-create-form]')) return;
  event.preventDefault();
  event.stopImmediatePropagation();
  const name = form.elements.name;
  const description = form.elements.description;
  const error = self.querySelector('[data-space-create-error]');
  const inline = self.hasAttribute('data-inline') || self.hasAttribute('data-space-duplicate');
  name.value = name.value.trim();
  if (description) description.value = description.value.trim();
  // A name you already have, in the row's words: the sheet lists them.
  const taken = inline && [...(self.closest('[data-spaces-sheet]')?.querySelectorAll('.hub-row .hub-name') ?? [])]
    .some((other) => other.textContent.trim().toLowerCase() === name.value.toLowerCase());
  if (!name.value || taken) {
    event.preventDefault();
    event.stopImmediatePropagation();
    if (error) error.textContent = !name.value
      ? (inline ? 'Give the space a name.' : 'Enter a name for this space.')
      : `You already have a space called ${name.value}.`;
    if (inline) name.setAttribute('aria-invalid', 'true');
    name.focus();
    return;
  }
  name.removeAttribute('aria-invalid');
  if (self.hasAttribute('busy')) {
    event.preventDefault();
    event.stopImmediatePropagation();
    return;
  }
  if (error) error.textContent = '';
  self.setAttribute('busy', '');
  if (inline) {
    const hub = self.closest('hub-discover');
    self.__waits = [...self.querySelectorAll('[data-space-create-submit]')]
      .map((control) => hub?.waiting?.(control, self.hasAttribute('data-space-duplicate') ? 'duplicating' : 'Creating…', 0) ?? (() => {}));
  } else {
    for (const control of self.querySelectorAll('[data-space-create-submit]')) control.disabled = true;
  }
  self.create(form);
}
