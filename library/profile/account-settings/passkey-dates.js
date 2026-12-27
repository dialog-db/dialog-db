(self) => {
  for (const date of self.querySelectorAll('[data-settings-passkey-created]')) {
    const seconds = Number(date.textContent.trim());
    if (!Number.isFinite(seconds) || seconds <= 0) continue;
    const created = new Date(seconds * 1000);
    if (Number.isNaN(created.getTime())) continue;
    // The year only when it isn't this one.
    const year = created.getFullYear() === new Date().getFullYear() ? {} : { year: 'numeric' };
    date.textContent = new Intl.DateTimeFormat(undefined, {
      month: 'short', day: 'numeric', ...year
    }).format(created);
  }
  // Removing a passkey is not offered yet (BUG-323); the only
  // passkey says so already, since it never can be.
  const note = self.querySelector('[data-passkeys-note]');
  const count = self.querySelectorAll('.passkey-list .hub-item').length;
  const text = count === 1
    ? 'This is your only passkey. Add another for a second way to sign in.'
    : 'Your device, browser or password manager stores your passkey.';
  if (note && note.textContent !== text) note.textContent = text;
}
