(self) => {
  if (!self.hidden) return;
  self._opener = document.activeElement;
  self.hidden = false;
  (self.querySelector('input:not([type=hidden])') ?? self.querySelector('[data-row-cancel]'))?.focus();
}
