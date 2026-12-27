(self) => {
  if (self.__wired) return;
  self.__wired = true;
  self.addEventListener('submit', event => self.validate(event), true);
  self.addEventListener('click', event => {
    const duplicate = event.target?.closest?.('[data-space-duplicate-open]');
    if (duplicate) {
      self.querySelector('[data-space-duplicate]')?.open?.();
      return;
    }
    const rename = event.target?.closest?.('[data-space-rename-open]');
    if (rename) {
      self.removeAttribute('busy');
      const submit = self.querySelector('[data-space-rename-submit]');
      if (submit) submit.disabled = false;
      const error = self.querySelector('[data-space-rename-error]');
      if (error) error.textContent = '';
      self.querySelector('[data-space-rename-form]')?.reset();
      self.querySelector('[data-space-rename-dialog]')?.show?.();
      requestAnimationFrame(() => {
        const input = self.querySelector('[data-space-rename-input]');
        input?.focus(); input?.select?.();
      });
      return;
    }
  });
}
