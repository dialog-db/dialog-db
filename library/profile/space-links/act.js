async (self, button, word, run) => {
  if (self._busy) return;
  self._busy = true;
  const done = self.hub()?.waiting?.(button, word) ?? (() => {});
  try { await run(); }
  finally { done(); self._busy = false; }
}
