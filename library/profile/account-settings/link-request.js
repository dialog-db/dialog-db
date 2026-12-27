(self) => {
  const at = self.context();
  if (at.path !== '/settings/link') return null;
  const params = new URLSearchParams(at.search);
  const audience = params.get('audience');
  const callback = params.get('callback');
  if (!audience || !callback) return null;
  const name = (params.get('name') ?? '').trim() || 'Tonk connection';
  return { audience, callback, name, expectedAccount: params.get('expectedAccount') };
}
