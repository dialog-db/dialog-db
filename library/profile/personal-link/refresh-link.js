(self) => {
  const row = self.closest('.hub-row');
  const access = row?.querySelector('space-access');
  const s = access?._session;
  const show = !!(row?.hasAttribute('data-open') && access.dataset.section === 'sharing' &&
    s?.ready && s.canInvite && !access.gate() && !s.panel);
  self.hidden = !show;
  if (!show) {
    clearTimeout(self._timer);
    self._state = null;
    self.replaceChildren();
    return;
  }
  if (self._state?.session === s) return;
  self._state = {session:s};
  self.updateLink('inspect');
}
