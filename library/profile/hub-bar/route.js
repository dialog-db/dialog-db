(self) => {
  const path = window.tonk?.context?.path;
  if (typeof path !== 'string' || !path) return;
  if (self.getAttribute('path') !== path) self.setAttribute('path', path);
  const account = path === '/account' || path === '/settings' || path.startsWith('/settings/');
  const page = self.closest('.hub-page') ?? self;
  for (const [selector, current] of [
    ['[data-account-trigger], [data-account-nav]', account],
    ['[data-return-spaces]', !account],
  ]) {
    for (const cell of page.querySelectorAll(selector)) {
      if (current) cell.setAttribute('aria-current', 'page');
      else cell.removeAttribute('aria-current');
    }
  }
  // Your name opens the account sheet and, pressed again, closes it.
  const open = String(path === '/settings');
  const discover = page.querySelector('hub-discover');
  if (discover) discover.inert = open === 'true';
  for (const trigger of page.querySelectorAll('.hub-top [data-account-trigger]')) {
    if (trigger.getAttribute('aria-expanded') !== open) trigger.setAttribute('aria-expanded', open);
  }
}
