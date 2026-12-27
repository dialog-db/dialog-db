(self, button) => {
  if (!button || !button.hasAttribute('data-waiting')) return;
  clearTimeout(button._wait);
  button.removeAttribute('data-waiting');
  button.removeAttribute('aria-busy');
  button.removeAttribute('aria-disabled');
  button.style.minWidth = '';
  if (button.dataset.label) button.textContent = button.dataset.label;
}
