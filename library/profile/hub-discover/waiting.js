(self, button, word, delay = 400) => {
  if (!button) return () => {};
  const label = button.innerHTML;
  button.setAttribute('aria-disabled', 'true');
  const show = () => {
    button.style.minWidth = `${button.getBoundingClientRect().width}px`;
    button.textContent = word;
    button.setAttribute('aria-busy', 'true');
  };
  const timer = delay ? setTimeout(show, delay) : null;
  if (!delay) show();
  return () => {
    clearTimeout(timer);
    if (button.getAttribute('aria-busy') === 'true') button.innerHTML = label;
    button.removeAttribute('aria-busy');
    button.removeAttribute('aria-disabled');
    button.style.minWidth = '';
  };
}
