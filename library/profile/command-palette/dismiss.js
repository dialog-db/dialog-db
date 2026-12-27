(self, restore = false) => {
  const panel = self.closest('.space-commands');
  if (!panel?.hasAttribute('commanding')) return;
  panel.removeAttribute('commanding');
  if (restore) self.__return?.focus?.({ preventScroll: true });
  self.__asked = null;
  // The next opening is a new expression, and reads memory afresh.
  self.__expression = null;
  self.__memory = null;
  self.__typed = '';
  self.__input.value = '';
  self.__proposals = [];
  self.render();
}
