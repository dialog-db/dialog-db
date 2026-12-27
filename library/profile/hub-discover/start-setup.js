(self, open) => {
  const toggle = self.querySelector('[data-start-toggle]');
  toggle.setAttribute('aria-expanded', String(open));
  toggle.focus();
}
