(self) => {
  if (self.hasAttribute('hidden')) return;
  const text = self.getAttribute('text');
  if (!text) return;
  window.tonk?.setTitle?.(text);
}
