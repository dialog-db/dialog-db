(self) => {
  if (self.__wired) return;
  self.__wired = true;
  self.addEventListener('submit', (event) => {
    const form = event.target?.closest?.('[data-join-paste-form]');
    if (!form || !self.contains(form)) return;
    event.preventDefault();
    self.join(form);
  });
  self.addEventListener('input', (event) => {
    const form = event.target?.closest?.('[data-join-paste-form]');
    if (form && self.contains(form)) self.settle(form);
  });
  // A step with a field starts with focus in it, except on touch,
  // where focus would raise the keyboard over the page. Only the
  // bare /join page shows this form.
  const page = self.closest('[data-path]');
  const touch = window.matchMedia?.('(pointer: coarse)')?.matches;
  if (page?.dataset.path === '/join' && !touch) {
    self.querySelector('input[name="link"]')?.focus({ preventScroll: true });
  }
}
