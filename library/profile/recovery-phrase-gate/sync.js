(self) => {
  const ack = self.querySelector('[data-recovery-ack]');
  const button = self.querySelector('[data-add-recovery-phrase]');
  if (button) button.disabled = !ack?.checked;
}
