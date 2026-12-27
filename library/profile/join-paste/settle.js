(self, form) => {
  const input = form.querySelector('input[name="link"]');
  const error = form.querySelector('[data-join-paste-error]');
  // The error sits under its field and goes as soon as the field is
  // right, not on the next submit.
  if (error.hidden || !self.link(input)) return;
  error.hidden = true;
  input.removeAttribute('aria-invalid');
  input.setAttribute('aria-describedby', 'join-paste-hint');
}
