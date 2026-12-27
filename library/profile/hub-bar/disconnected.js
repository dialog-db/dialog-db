(self) => {
  if (self._moved) window.removeEventListener('tonk:context', self._moved);
  if (self._option) window.removeEventListener('click', self._option, true);
  self._option = null;
}
