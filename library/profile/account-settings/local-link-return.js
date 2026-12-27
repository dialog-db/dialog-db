(self, callback, fields) => {
  let target;
  try { target = new URL(callback); } catch { self.status('the callback address is invalid'); return; }
  const loopback = target.protocol === 'http:' && target.hostname === '127.0.0.1' && !!target.port
    && target.pathname === '/' && !target.search && !target.hash && !target.username && !target.password;
  if (!loopback) { self.status('the callback is not a Tonk loopback address'); return; }
  target.hash = new URLSearchParams(fields).toString();
  window.tonk?.navigate?.(target.toString());
}
