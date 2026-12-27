(self) => {
  const at = self.context();
  if (at.path !== '/settings/link') return null;
  const params = new URLSearchParams(at.search);
  if (params.has('audience')) return null;
  const via = (params.get('via') ?? '').trim();
  if (!via) return null;
  let origin = null;
  try { origin = new URL(via).origin; } catch {}
  const hash = at.hash ?? '';
  const answer = new URLSearchParams(hash.replace(/^#/, ''));
  return {
    via,
    origin,
    request: params.get('request'),
    granted: answer.has('authorize'),
    denied: answer.get('deny'),
    href: `${at.origin}${at.path}${at.search}${hash}`,
  };
}
