(self) => {
  const panel = self.closest('.space-commands');
  const line = document.querySelector('space-line');
  if (!panel || !line?.offsetHeight || !self.getAttribute('space')) return;
  if (panel.hasAttribute('commanding')) return self.dismiss(true);
  if (line._open) line.setOpen(null);
  self.__return = document.activeElement;
  self.__heading.firstChild.textContent = line.spaceName();
  self.__heading.lastChild.textContent = self.getAttribute('branch') || 'main';
  panel.setAttribute('commanding', '');
  self.reset();
  requestAnimationFrame(() => {
    if (panel.hasAttribute('commanding')) self.__input.focus({ preventScroll: true });
  });
}
