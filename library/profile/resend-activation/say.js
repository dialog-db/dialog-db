(self, text) => {
  const status = self.querySelector('[data-resend-status]');
  if (status) status.textContent = text;
}
