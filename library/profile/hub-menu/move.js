(self, step) => {
  const items = self.items();
  if (!items.length) return;
  const at = items.indexOf(document.activeElement);
  const next = at < 0
    ? (step > 0 ? 0 : items.length - 1)
    : (at + step + items.length) % items.length;
  items[next].focus({ preventScroll: true });
}
