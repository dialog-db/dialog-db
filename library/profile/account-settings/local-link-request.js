(self) => {
  const at = self.context();
  if (at.path !== '/settings/link') return null;
  const params = new URLSearchParams(at.search);
  if (params.get('intent') !== 'local-space-link') return null;
  const request = params.get('request');
  if (!request) return null;
  return { request, approval: params.get('approval'), consent: params.get('consent'),
           invite: params.get('invite'), provisioned: params.get('provisioned') };
}
