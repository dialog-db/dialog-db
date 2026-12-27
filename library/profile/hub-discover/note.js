(self, text) => {
  const sheet = self.querySelector('[data-spaces-sheet]');
  const slot = sheet?.querySelector('[data-hub-receipt]');
  if (!slot) return;
  slot.textContent = text;
  slot.hidden = false;
  const button = sheet.querySelector('[data-hub-undo]');
  self._undo = null;
  if (button) button.hidden = true;
  const live = sheet.querySelector('[data-hub-live]');
  if (live) live.textContent = text;
}
