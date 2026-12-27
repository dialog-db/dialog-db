(self) => {
  const sheet = self.querySelector('[data-spaces-sheet]');
  const display = sheet?.querySelector(':scope > tonk-display');
  if (!sheet || !display) return;
  const state = display.getAttribute('data-state');
  const list = !state || state === 'loading' ? 'loading'
    : state === 'offline' && !display.querySelector('.space-card') ? 'failed' : 'ready';
  if (state === 'empty') sheet.setAttribute('data-empty', '');
  else if (state !== 'ready') sheet.removeAttribute('data-empty');
  if (sheet.dataset.list === list) return;
  sheet.dataset.list = list;
  if (list === 'loading') sheet.setAttribute('aria-busy', 'true'); else sheet.removeAttribute('aria-busy');
  for (const button of sheet.querySelectorAll('.hub-line [data-new-space]')) button.disabled = list === 'loading';
  // Keep the same controls in place even when there is no collection yet.
  const collection = display.querySelector('hub-collection');
  const count = sheet.querySelector('[data-space-count]');
  if (list === 'ready' && collection?.count) collection.count();
  else if (count) {
    count.textContent = list === 'loading' ? 'loading' : list === 'ready' ? '0' : '';
    sheet.querySelector('[data-space-sort]').disabled = true;
    sheet.querySelector('[data-space-search]').disabled = true;
  }
}
