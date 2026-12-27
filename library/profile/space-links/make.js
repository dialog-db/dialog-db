(self, button) => self.act(button, 'making', async () => {
  self._error = '';
  let made;
  try {
    made = await self.mint(null, { isDefault: !self._rows?.some(row => row.default), role: self._linkRole, ...(self._linkDays ? { expiresAt: Math.floor(Date.now() / 1000) + self._linkDays * 86400 } : {}) });
  } catch (error) {
    // The row can predate remote attachment. A cached local disc
    // must never veto a passlink the worker would now accept.
    const access = self.closest('.hub-row')?.querySelector('space-access');
    const gate = access?.gate?.();
    if (gate) access.act(gate);
    self._error = 'Couldn’t make the link. ' + error.message;
    self._focus = '[data-link-submit]';
    self.render();
    return;
  }
  self._linkKind = null;
  self._error = made.copied ? '' : 'The link was made, but couldn’t be copied. Copy it from its row.';
  self.hub()?.receipt?.(['made a passlink for', self.dataset.name || 'this space']);
  self._focus = made.target ? `[data-link-copy="${made.target}"]` : '[data-link-new]';
  await self.load();
})
