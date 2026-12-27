(self, input) => {
  let link = null;
  try { link = new URL(input.value.trim()); } catch { link = null; }
  return link && ['https:', 'http:'].includes(link.protocol) ? link : null;
}
