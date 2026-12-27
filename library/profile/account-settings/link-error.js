(self, text) => {
  const error = self.querySelector('[data-link-error]');
  // The rows observer watches this subtree, and describe calls this
  // on every mutation: writing the same words again would loop.
  if (!error || (error.textContent === text && error.hidden === !text)) return;
  error.textContent = text;
  error.hidden = !text;
  if (text) error.focus({ preventScroll: true });
}
