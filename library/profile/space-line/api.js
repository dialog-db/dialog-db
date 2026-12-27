(self, path, body) => {
  const origin = window.tonk?.context?.origin ?? window.location.origin;
  const init = body === undefined ? {} : { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) };
  init.signal = AbortSignal.timeout(30000);
  return window.fetch(`${origin}${path}`, init).then(async (response) => {
    const text = await response.text();
    if (!response.ok) throw new Error(text || String(response.status));
    return text ? JSON.parse(text) : null;
  });
}
