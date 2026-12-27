(self) => {
  const open = self.context().path === '/settings';
  const was = self._sheetOpen;
  self._sheetOpen = open;
  if (!open || was || window.matchMedia?.('(pointer: coarse)')?.matches) return;
  let tries = 0;
  const attempt = () => {
    const name = self.querySelector('[data-account-sheet] [data-settings-name]');
    if (name) { name.focus(); return; }
    if (++tries < 20 && self._sheetOpen) setTimeout(attempt, 100);
  };
  requestAnimationFrame(attempt);
}
