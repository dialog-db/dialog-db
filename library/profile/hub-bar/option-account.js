(self, event) => {
  if (!event.altKey) return;
  const trigger = event.target?.closest?.('[data-account-trigger]');
  if (!trigger || !self.contains(trigger)) return;
  if (trigger.getAttribute('href') !== '/account') return;
  trigger.setAttribute('href', '/account?via');
  setTimeout(() => {
    if (trigger.getAttribute('href') === '/account?via') trigger.setAttribute('href', '/account');
  }, 0);
}
