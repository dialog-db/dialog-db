(self) => {
  const at = self.context();
  if (at.path !== '/settings/link') return null;
  const outcome = new URLSearchParams(at.search).get('link');
  return { ok: 'connected', denied: 'denied', invalid: 'denied' }[outcome] ?? null;
}
