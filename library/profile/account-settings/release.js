(self, button) => {
  if (!button) return;
  clearTimeout(button._say);
  if (button.dataset.idle) button.textContent = button.dataset.idle;
  button.removeAttribute('aria-busy');
  button.removeAttribute('aria-disabled');
  button.style.minWidth = '';
}
