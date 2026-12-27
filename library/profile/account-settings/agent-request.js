(self) => {
  const at = self.context();
  if (at.path !== '/settings/agent') return null;
  return new URLSearchParams(at.search).get('request') || null;
}
