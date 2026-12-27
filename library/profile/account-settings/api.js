(self, path, body) => {
  const init = body === undefined ? {} : { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) };
  return window.fetch(`${self.context().origin}${path}`, init).then(async (response) => {
    const text = await response.text();
    if (!response.ok) { const error = new Error(text || String(response.status)); error.status = response.status; throw error; }
    return text ? JSON.parse(text) : null;
  });
}
