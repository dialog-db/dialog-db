(self, words) => {
  const sheet = self.querySelector('[data-account-sheet]');
  const slot = sheet?.querySelector('[data-account-receipt]');
  if (!slot) return;
  const parts = words.map((word, i) => {
    if (i % 2 === 0) return document.createTextNode(`${i ? ' ' : ''}${word}${i < words.length - 1 ? ' ' : ''}`);
    const bold = document.createElement('b');
    bold.textContent = word;
    return bold;
  });
  slot.replaceChildren(...parts, document.createTextNode(' · by you'));
  slot.hidden = false;
  sheet.querySelector('[data-account-line]')?.classList.add('hub-sr');
  const retry = sheet.querySelector('[data-account-retry]');
  if (retry) retry.hidden = true;
  self._retry = null;
  const live = sheet.querySelector('[data-account-live]');
  if (live) live.textContent = slot.textContent;
}
