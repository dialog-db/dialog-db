(self) => {
  if (self.__wired) return;
  self.__wired = true;
  self.addEventListener('submit', event => self.validate(event), true);
  self.addEventListener('click', event => {
    if (event.target?.closest?.('[data-space-create-open]')) {
      self.open();
    } else if (event.target?.closest?.('[data-space-create-cancel]')) {
      self.fold();
    }
  });
  // An error clears as the name is typed.
  self.addEventListener('input', event => {
    if (!event.target?.matches?.('input[name="name"]')) return;
    const error = self.querySelector('[data-space-create-error]');
    if (error?.textContent) error.textContent = '';
    event.target.removeAttribute('aria-invalid');
  });
  // Escape closes the new space row, as `not now` does.
  self.addEventListener('keydown', event => {
    if (event.key !== 'Escape' || !self.hasAttribute('data-inline')) return;
    if (!event.target?.closest?.('form[data-space-create-form]')) return;
    event.stopPropagation();
    self.fold();
  });
  // A page whose whole purpose is this dialog (/seed) opens it on
  // arrival rather than waiting for a click.
  if (self.hasAttribute('autoopen')) requestAnimationFrame(() => self.open());
}
