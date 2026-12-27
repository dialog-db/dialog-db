(self, text, retry) => {
  const sheet = self.querySelector('[data-account-sheet]');
  const slot = sheet?.querySelector('[data-account-receipt]');
  if (!slot) return;
  slot.textContent = text;
  slot.hidden = false;
  sheet.querySelector('[data-account-line]')?.classList.add('hub-sr');
  const button = sheet.querySelector('[data-account-retry]');
  self._retry = retry;
  if (button) { button.hidden = false; button.focus(); }
  const live = sheet.querySelector('[data-account-live]');
  if (live) live.textContent = text;
}
