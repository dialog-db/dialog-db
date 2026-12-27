(self) => {
  if (self._wired) return;
  self._wired = true;
  self.addEventListener('click', async event => {
    const button = event.target.closest('button');
    if (!button) return;
    const status = self.querySelector('[role=status]');
    const example = self.querySelector('blockquote').textContent;
    try {
      await navigator.clipboard.writeText('In the Tonk space ' + self.dataset.subject + ', ' + example);
      status.textContent = 'Copied';
    } catch (_) {
      status.textContent = 'Clipboard unavailable. Copy the example and tell your agent which space to use.';
    }
  });
}
