(self, event) => {
  const form = event.target.closest?.('[data-profile-rename-form]');
  if (!form) return;
  event.preventDefault();
  event.stopImmediatePropagation();
  const input = form.elements?.name;
  const error = form.querySelector('[data-profile-rename-error]');
  if (form.getAttribute('aria-busy') === 'true') return;
  const was = (input?.dataset.was ?? input?.value ?? '').trim();
  const name = (input?.value ?? '').trim();
  if (!name) {
    if (input) {
      input.value = was;
      input.setAttribute('aria-invalid', 'true');
    }
    if (error) error.textContent = 'Your name can’t be empty.';
    return;
  }
  input.value = name;
  input.removeAttribute('aria-invalid');
  if (error) error.textContent = '';
  if (name === was) return;
  form.setAttribute('aria-busy', 'true');
  self.profileNameSave(form, name, was);
}
