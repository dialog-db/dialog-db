(self, action) => {
  const name = (self.dataset.spaceName ?? '').trim() || 'this space';
  const texts = {
    'delete-hosted': [
      'confirm space deletion',
      `Permanently delete ${name}? This account hosts it, so its copy on Tonk services is released along with the local data. Other members lose access. Your account and other spaces are untouched.`,
      'delete space',
    ],
    'delete-local': [
      'confirm space deletion',
      `Permanently delete ${name} from this device? This space has no Tonk-hosted copy, so its local data will be gone for good.`,
      'delete space',
    ],
    'leave': [
      'confirm leaving space',
      `Leave ${name}? This removes the space and its local data from this device. You'll need another invite link to join again. Other members keep access.`,
      'leave space',
    ],
  };
  const [heading, copy, submit] = texts[action] ?? texts.leave;
  self.querySelector('[data-space-remove-dialog]')?.setAttribute('aria-label', heading);
  const form = self.querySelector('form[data-remove]');
  if (form) form.textContent = copy;
  const safe = self.querySelector('[data-row-cancel]');
  if (safe) safe.textContent = action === 'leave' ? 'stay in space' : 'keep space';
  const button = self.querySelector('[data-space-remove-submit]');
  if (button) button.textContent = self.hasAttribute('busy')
    ? (action === 'leave' ? 'leaving' : 'deleting') : submit;
}
