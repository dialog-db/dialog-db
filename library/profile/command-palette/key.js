(self, event) => {
  const input = self.__input;
  const count = (self.__proposals || []).length;
  const suggested = input.selectionStart !== input.selectionEnd
    && input.selectionEnd === input.value.length;
  const down = event.key === 'ArrowDown' || (event.ctrlKey && event.key === 'n');
  const back = event.key === 'ArrowUp' || (event.ctrlKey && event.key === 'p');
  if (down || back) {
    event.preventDefault();
    if (!count) return;
    const step = down ? 1 : -1;
    self.__index = (self.__index + step + count) % count;
    self.suggest();
    self.render();
    return;
  }
  if (suggested && ((event.key === 'Tab' && !event.shiftKey) || event.key === 'ArrowRight')) {
    event.preventDefault();
    self.accept();
    return;
  }
  if (event.key === 'Escape') {
    // First Escape clears the line; the next one leaves command mode.
    event.preventDefault();
    event.stopPropagation();
    if (input.value) self.reset();
    else self.dismiss(true);
    return;
  }
  if (event.key === 'Enter') {
    event.preventDefault();
    self.run();
  }
}
