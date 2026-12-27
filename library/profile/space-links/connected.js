(self) => {
  // The actions draw at once, open or not; the links fill in when
  // the row opens.
  if (!self.querySelector('[data-link-new], [data-link-submit]')) self.render();
  const row = self.closest('.hub-row');
  if (row?.hasAttribute('data-open')) {
    row.querySelector('space-access')?.expandRow?.(true);
    if (!self.hidden) self.opened();
  }
  if (self.__wired) return;
  self.__wired = true;
  // Copying a link shown whole by hand takes the whole link.
  self.addEventListener('copy', (event) => {
    const from = getSelection()?.anchorNode;
    const el = (from?.nodeType === 1 ? from : from?.parentElement)?.closest?.('[data-whole]');
    if (!el || !self.contains(el)) return;
    event.clipboardData.setData('text/plain', el.dataset.whole);
    event.preventDefault();
  });
  self.addEventListener('change', event => {
    const input = event.target;
    if (!input.closest('.hub-linkform') || self._busy) return;
    if (input.name === 'role') self._linkRole = input.value;
    if (input.name === 'expires') self._linkDays = Number(input.value);
    if (input.name === 'view') self._linkView = input.value;
    self.chooseLink(input.name === 'kind' ? input.value : self._linkKind, input.matches('select') ? `select[name="${input.name}"]` : `input[name="${input.name}"]:checked`);
  });
  self.addEventListener('submit', event => {
    if (!event.target.matches('.hub-linkform')) return;
    event.preventDefault();
    const button = event.target.querySelector('[data-link-submit]');
    if (button.disabled || self._busy) return;
    if (self._linkKind === 'view') self.copyView(button);
    else self.make(button);
  });
  self.addEventListener('keydown', event => {
    if (event.key === 'Escape' && self._linkKind) {
      event.preventDefault();
      if (!self._busy) self.chooseLink(null, '[data-link-new]');
    }
  });
  self.addEventListener('click', (event) => {
    const target = event.target;
    const copy = target?.closest?.('[data-link-copy]');
    if (copy) { self.copy(copy); return; }
    const make = target?.closest?.('[data-link-new]');
    if (self._busy) return;
    if (target.closest('[data-link-retry]')) { self.load(); return; }
    if (make) {
      self._linkRole = 'write';
      self._linkDays = 0;
      self._linkView = '/';
      self.chooseLink(self._shareRole === null ? 'view' : 'pass', 'input[name=kind]:checked');
      return;
    }
    if (target.closest('[data-link-cancel]')) { self.chooseLink(null, '[data-link-new]'); return; }
    const ask = target?.closest?.('[data-link-ask]');
    if (ask) {
      self._ask = { what: ask.dataset.linkAsk, target: ask.dataset.target, kind: ask.dataset.kind };
      self._error = '';
      self._entering = true;
      self._focus = '[data-link-keep]';
      self.render();
      return;
    }
    if (target?.closest?.('[data-link-keep]')) {
      const what = self._ask?.what;
      self._ask = null;
      self._focus = `[data-link-ask="${what}"]`;
      self.render();
      return;
    }
    const yes = target?.closest?.('[data-link-do]');
    if (yes && self._ask) {
      const { what, target: cid, kind } = self._ask;
      return what === 'reset' ? self.reset(yes, cid) : self.unlink(yes, cid, kind);
    }
  });
  self.addEventListener('keydown', (event) => {
    if (event.key !== 'Escape' || !self._ask || self._busy) return;
    event.stopPropagation();
    const what = self._ask.what;
    self._ask = null;
    self._focus = `[data-link-ask="${what}"]`;
    self.render();
  });
}
