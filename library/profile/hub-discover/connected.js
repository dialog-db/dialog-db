(self) => {
  self.setupEndpoint();
  self.styled();
  self.agents();
  self.watchList();
  self.list();
  if (self.__wired) return;
  self.__wired = true;
  self.querySelector('[data-space-search]')?.addEventListener('input', () => {
    self.querySelector('hub-collection')?.filter();
  });
  // An agent approved in another tab shows on coming back here.
  window.addEventListener('focus', () => { if (self.isConnected) self.agents(); });
  self.addEventListener('keydown', event => {
    if (event.key !== 'Escape' || !event.target.closest('[data-start-sheet], [data-start-toggle][aria-expanded=true]')) return;
    if (event.repeat) { event.stopPropagation(); return; }
    const fold = event.target.closest('[data-fold][data-open]');
    const toggle = fold?.querySelector(':scope > .hub-help-h > button');
    if (toggle) { event.stopPropagation(); self.startHelp(toggle, false); toggle.focus(); }
    else if (self.querySelector('[data-start-toggle]').getClientRects().length) {
      event.stopPropagation();
      self.startSetup(false);
    }
  });
  self.addEventListener('click', event => {
    const setup = event.target.closest?.('[data-start-toggle]');
    if (setup) { self.startSetup(setup.getAttribute('aria-expanded') !== 'true'); return; }
    const starter = event.target?.closest?.('[data-start-sheet]');
    if (starter) {
      const toggle = event.target.closest('.hub-help-toggle');
      if (toggle) self.startHelp(toggle, toggle.getAttribute('aria-expanded') !== 'true');
      const copy = event.target.closest('[data-start-copy]');
      if (copy) self.copyStartPrompt(copy);
      if (event.target.closest('[data-start-create]')) self.querySelector('space-create[data-inline]')?.open();
      return;
    }
    if (event.target?.closest?.('[data-spaces-retry]')) { self.listRetry(); return; }
    if (event.target?.closest?.('[data-hub-undo]')) { self.undo(); return; }

  });
}
