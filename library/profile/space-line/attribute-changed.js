(self, name, before, after) => {
  if (!self._bar || before === after) return;
  if (name === 'path') {
    // A link in the space, the browser's back or forward, or a page
    // pressed here: the line follows, its list closed.
    self._open = null;
    self._trail = [];
    self.paint();
    self.load();
  } else if (name === 'state' || name === 'data-sync-status') {
    const disc = self._bar.querySelector('.tonk-disc');
    if (disc) disc.outerHTML = self.disc();
    // A remote attached or dropped changes what the status means.
    if (name === 'data-sync-status') self.upstream();
  } else if (name === 'repo' || name === 'branch' || name === 'space') {
    self._role = undefined;
    self._local = undefined;
    self.unmount();
    self.mount();
  }
}
