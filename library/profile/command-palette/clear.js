(self) => {
  clearTimeout(self.__clearing);
  if (self.__status) self.__status.remove();
  self.__status = null;
  const panel = self.closest('.space-commands');
  if (panel) panel.removeAttribute('data-command-status');
}
