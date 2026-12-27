(self, text, retry, wait) => {
  self.note(text);
  const button = self.querySelector('[data-spaces-sheet] [data-hub-undo]');
  if (!button) return;
  self._undo = { run: retry, again: true, wait };
  button.hidden = false;
  button.disabled = false;
  button.removeAttribute('aria-busy');
  button.removeAttribute('aria-disabled');
  button.textContent = 'try again';
  button.dataset.wait = wait || 'trying';
  button.focus();
}
