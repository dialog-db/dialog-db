(self) => {
  const display = self.querySelector('[data-spaces-sheet] > tonk-display');
  self._listObserver?.disconnect();
  if (!display) return;
  const observer = new MutationObserver(() => self.list());
  observer.observe(display, { attributes: true, attributeFilter: ['data-state'], childList: true });
  self._listObserver = observer;
}
