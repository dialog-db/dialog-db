(self) => {
  self.route();
  const moved = () => self.route();
  window.addEventListener('tonk:context', moved);
  self._moved = moved;
  if (self._option) window.removeEventListener('click', self._option, true);
  self._option = (event) => { self.optionAccount(event); self.toggleAccount(event); };
  window.addEventListener('click', self._option, true);
}
