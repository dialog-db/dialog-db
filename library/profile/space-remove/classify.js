(self) => {
  const action = self.action();
  if (self.getAttribute('data-space-action') !== action) {
    self.setAttribute('data-space-action', action);
  }
  const opener = self.querySelector('[data-space-remove-open]');
  if (!opener) return;
  opener.textContent = action === 'leave' ? 'leave space' : 'delete space';
  opener.removeAttribute('disabled');
}
