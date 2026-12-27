(self, button, target) => self.act(button, 'resetting', async () => {
  const subject = self.dataset.space;
  self._replaced ??= new Set();
  try {
    if (!self._replaced.has(target)) {
      const made = await self.mint(target);
      self._replaced.add(target);
      self._copiedReset = made.copied;
    }
    await self.api(`/api/repository/${encodeURIComponent(subject)}/invites/${encodeURIComponent(target)}/revoke`, {});
  } catch (_) {
    self._ask = { ...self._ask, failed: 'Couldn’t reset the passlink, so the old one still works.' };
    self._focus = '[data-link-do]';
    self.render();
    return;
  }
  self._replaced.delete(target);
  self.made().delete(target);
  self._ask = null;
  self._error = self._copiedReset ? '' : 'The new link couldn’t be copied. Copy it from its row.';
  self.hub()?.receipt?.(['reset the default passlink of', self.dataset.name || 'this space']);
  self._focus = '[data-link-ask="reset"]';
  await self.load();
})
