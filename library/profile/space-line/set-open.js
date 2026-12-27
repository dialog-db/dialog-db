(self, key, how = {}) => {
  const was = self._open;
  self._open = key;
  self._trail = [];
  self._instant = !!how.keyboard;
  self.paint();
  const bar = self._bar;
  if (key) (bar.querySelector('#tonk-path-list [aria-current]') || bar.querySelector('#tonk-path-list .tonk-path-go'))?.focus();
  else if (how.restore && was) {
    const from = bar.querySelector(`[data-open="${CSS.escape(was)}"]`);
    // A step that folded into … while its list was open gives focus to ….
    const next = from && from.offsetParent ? from : [...bar.querySelectorAll('[data-step="more"] button, [data-step="here"] button')].find((b) => b.offsetParent);
    next?.focus();
  }
}
