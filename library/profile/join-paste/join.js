(self, form) => {
  const input = form.querySelector('input[name="link"]');
  const error = form.querySelector('[data-join-paste-error]');
  const link = self.link(input);
  if (!link) {
    error.textContent = 'That isn’t a link. Paste the whole share link, starting with https://';
    error.hidden = false;
    input.setAttribute('aria-invalid', 'true');
    input.setAttribute('aria-describedby', 'join-paste-error join-paste-hint');
    input.focus();
    return;
  }
  error.hidden = true;
  input.removeAttribute('aria-invalid');
  input.setAttribute('aria-describedby', 'join-paste-hint');
  const origin = window.tonk?.context?.origin ?? window.location.origin;
  self.dispatchEvent(new CustomEvent('mount', {
    bubbles: true,
    detail: { href: `${origin}/join/${link.href}` },
  }));
}
