(self, segment) => {
  let text = segment;
  try { text = decodeURIComponent(segment); } catch (_) {}
  text = text.replace(/^tonk:/, '').replace(/[-_]+/g, ' ').trim();
  return text || segment;
}
