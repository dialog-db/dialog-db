(self, button) => {
  if (!button || button.hasAttribute('data-waiting')) return;
  button.dataset.label ??= button.textContent;
  button.setAttribute('data-waiting', '');
  clearTimeout(button._wait);
  button._wait = setTimeout(() => {
    if (!button.hasAttribute('data-waiting')) return;
    button.style.minWidth = `${button.getBoundingClientRect().width}px`;
    button.textContent = button.dataset.wait;
    button.setAttribute('aria-busy', 'true');
    button.setAttribute('aria-disabled', 'true');
  }, 400);
}
