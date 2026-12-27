(self) => {
  self.classify();
  if (self.__wired) return;
  self.__wired = true;
  self.addEventListener('submit', (event) => {
    const form = event.target;
    if (!form?.matches?.('form[data-remove]')) return;
    event.preventDefault();
    event.stopImmediatePropagation();
    if (!self.hasAttribute('busy')) self.submit(form);
  }, true);
  self.addEventListener('click', (event) => {
    if (!event.target?.closest?.('[data-space-remove-open]')) return;
    self.prepare(self.action());
    const dialog = self.querySelector('[data-space-remove-dialog]');
    dialog?.show?.();
  });
}
