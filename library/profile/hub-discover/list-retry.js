(self) => {
  const display = self.querySelector('[data-spaces-sheet] > tonk-display');
  if (!display) return;
  const fresh = document.createElement('tonk-display');
  fresh.setAttribute('model', 'xyz.tonk/space');
  fresh.append(...display.querySelectorAll(':scope > [slot]'));
  display.replaceWith(fresh);
  self.watchList();
  self.list();
  self.querySelector('[data-spaces-line]')?.focus();
}
