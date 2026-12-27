(self, path, body) => {
  const origin = window.tonk?.context?.origin ?? window.location.origin;
  const init = body === undefined ? {} : { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) };
  // A read that hangs must not hold the row: it fails, and says so.
  init.signal = AbortSignal.timeout(30000);
  return window.fetch(`${origin}${path}`, init).then(async (response) => {
    const text = await response.text();
    if (!response.ok) {
      let message = text;
      try { message = JSON.parse(text)?.error?.message ?? text; } catch (_) {}
      throw new Error(message || String(response.status));
    }
    return text ? JSON.parse(text) : null;
  });
}
