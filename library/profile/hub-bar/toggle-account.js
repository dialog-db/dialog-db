(self, event) => {
  const trigger = event.target?.closest?.('[data-account-trigger]');
  if (!trigger || !self.contains(trigger) || event.altKey) return;
  if (trigger.getAttribute('aria-expanded') !== 'true') return;
  event.preventDefault();
  event.stopImmediatePropagation();
  window.tonk?.navigate?.('/');
}
