(self) => {
  const via = self.viaRequest();
  if (!via) return false;
  self.text('[data-via-origin]', via.origin ?? via.via);
  const go = self.querySelector('[data-via-continue]');
  if (go) {
    if (go.dataset.via !== (via.origin ?? '')) go.dataset.via = via.origin ?? '';
    const answered = !!via.request;
    if (go.hidden !== answered) go.hidden = answered;
  }
  self.pane('via');
  if (!via.origin) {
    self.status('the address to sign in through is not a valid URL');
  } else if (via.request && via.denied) {
    self.status(`${via.origin} did not approve this browser: ${via.denied}`);
  } else if (via.request && via.granted && !self.hasAttribute('data-via-finishing')) {
    self.status('Signing in…');
    const display = self.closest('tonk-display');
    const hand = () => {
      if (self.hasAttribute('data-via-finishing')) return;
      if (!display?.hasAttribute('data-bound')) return;
      self._viaBound?.disconnect();
      self._viaBound = null;
      self.setAttribute('data-via-finishing', '');
      self.querySelector('[data-via-return]')?.dispatchEvent(
        new CustomEvent('sign-in-via-return', { bubbles: true, detail: { href: via.href } }));
    };
    hand();
    if (display && !self.hasAttribute('data-via-finishing') && !self._viaBound) {
      self._viaBound = new MutationObserver(hand);
      self._viaBound.observe(display, { attributes: true, attributeFilter: ['data-bound'] });
    }
  }
  return true;
}
