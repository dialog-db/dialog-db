(self) => {
  const request = self.linkRequest();
  if (!request) return;
  let target;
  try { target = new URL(request.callback); } catch { self.status('the authorization callback address is invalid'); return; }
  const loopback = target.protocol === 'http:' && target.hostname === '127.0.0.1' && !!target.port
    && target.pathname === '/' && !target.search && !target.hash && !target.username && !target.password;
  if (!loopback && !self.webCallback(request.callback)) {
    self.status('the authorization callback is neither a Tonk loopback address nor an https page');
    return;
  }
  const fields = new URLSearchParams([['deny', 'declined in the browser'], ['redirect', `${self.context().origin}/settings/link`]]);
  target.hash = fields.toString();
  window.tonk?.navigate?.(target.toString());
}
