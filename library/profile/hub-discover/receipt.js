(self, words, undo) => {
  const sheet = self.querySelector('[data-spaces-sheet]');
  const slot = sheet?.querySelector('[data-hub-receipt]');
  if (!slot) return;
  const parts = words.map((word, i) => {
    if (i % 2 === 0) return document.createTextNode(`${i ? ' ' : ''}${word}${i < words.length - 1 ? ' ' : ''}`);
    const bold = document.createElement('b');
    bold.textContent = word;
    return bold;
  });
  slot.replaceChildren(...parts);
  slot.hidden = false;
  const button = sheet.querySelector('[data-hub-undo]');
  self._undo = typeof undo === 'function' ? { run: undo, words } : null;
  if (button) {
    button.hidden = !self._undo;
    button.disabled = false;
    button.textContent = 'undo';
  }
  const live = sheet.querySelector('[data-hub-live]');
  if (live) live.textContent = slot.textContent;
}
