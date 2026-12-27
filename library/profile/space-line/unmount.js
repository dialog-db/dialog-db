(self) => {
  self._asked = null;
  self._retries = 0;
  clearTimeout(self._retryAccess);
  for (const undo of self._off ?? []) undo();
  self._off = [];
  self._size?.disconnect();
  self._name?.disconnect();
  document.documentElement.style.removeProperty('--tonk-space-line');
  self._bar = null;
  self.replaceChildren();
}
