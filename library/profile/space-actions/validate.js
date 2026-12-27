(self, event) => {
  const form = event.target;
  if (!form?.matches?.('form[data-space-rename-form]')) return;
  const input = form.elements.name;
  const error = self.querySelector('[data-space-rename-error]');
  input.value = input.value.trim();
  const ownRow = self.closest('.hub-row');
  const rows = self.closest('[data-spaces-sheet]')?.querySelectorAll('.hub-row') ?? [];
  const taken = [...rows].some(row => row !== ownRow &&
    row.querySelector('.hub-name')?.textContent.trim().toLowerCase() === input.value.toLowerCase());
  if (!input.value || taken) {
    event.preventDefault();
    event.stopImmediatePropagation();
    if (error) error.textContent = taken
      ? `You already have a space called ${input.value}.` : 'Give the space a name.';
    input.setAttribute('aria-invalid', 'true');
    input.focus();
    return;
  }
  input.removeAttribute('aria-invalid');
  if (self.hasAttribute('busy')) {
    event.preventDefault();
    event.stopImmediatePropagation();
    return;
  }
  event.preventDefault();
  event.stopImmediatePropagation();
  if (error) error.textContent = '';
  if (input.value === input.defaultValue.trim()) {
    self.querySelector('[data-space-rename-dialog]')?.close?.();
    return;
  }
  self.setAttribute('busy', '');
  const submit = self.querySelector('[data-space-rename-submit]');
  if (submit) submit.disabled = true;
  self.rename(form, input.value);
}
