(self) => {
  self._nameReader?.cancel().catch(() => {});
  self._nameReader = null;
  if (self._moved) window.removeEventListener('tonk:context', self._moved);
  self._resolved?.disconnect();
  self._viaBound?.disconnect();
  self._viaBound = null;
  if (self._torn) window.removeEventListener('tonk:registration-closed', self._torn);
  if (self._moveSeat) {
    window.removeEventListener('resize', self._moveSeat);
    window.removeEventListener('scroll', self._moveSeat, true);
  }
  self._teardown?.();
  self._teardown = null;
}
