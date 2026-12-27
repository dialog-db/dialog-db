(self, button, word) => {
  if (!button || button.getAttribute('aria-disabled') === 'true') return;
  button.dataset.idle ??= button.textContent;
  button.setAttribute('aria-disabled', 'true');
  clearTimeout(button._say);
  button._say = setTimeout(() => {
    button.style.minWidth = `${button.getBoundingClientRect().width}px`;
    button.textContent = word;
    button.setAttribute('aria-busy', 'true');
  }, 400);
}
