(self) => {
  self.setAttribute('contenteditable', 'false');
  self.setAttribute('role', 'textbox');
  if (self.__wired) return;
  self.__wired = true;
  let before = '';
  self.addEventListener('dblclick', () => {
    self.setAttribute('contenteditable', 'plaintext-only');
    self.focus();
  });
  self.addEventListener('focus', () => {
    before = self.textContent ?? '';
  });
  self.addEventListener('keydown', (event) => {
    if (event.key === 'Enter') {
      event.preventDefault();
      self.blur();
    } else if (event.key === 'Escape') {
      event.preventDefault();
      self.textContent = before;
      self.blur();
    }
  });
  self.addEventListener('blur', () => {
    const current = self.textContent ?? '';
    self.setAttribute('contenteditable', 'false');
    if (current === before) return;
    self.dispatchEvent(new Event('change', { bubbles: true }));
  });
}
