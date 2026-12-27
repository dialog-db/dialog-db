(self, button, target, kind) => self.act(button, 'removing', async () => {
  const subject = self.dataset.space;
  const row = (self._rows ?? []).find((each) => each.target === target) ?? { kind };
  try {
    if (kind === 'agent') {
      const result = await self.api(`/api/account/connections/${encodeURIComponent(target)}/revoke`, {});
      if (result?.status !== 'revoked') throw new Error('not confirmed');
    } else {
      await self.api(`/api/repository/${encodeURIComponent(subject)}/invites/${encodeURIComponent(target)}/revoke`, {});
    }
  } catch (_) {
    self._ask = null;
    self.render();
    self.hub()?.fail?.(`Couldn’t remove the ${self.linkName(row)}, so it still works.`,
      () => self.unlink(null, target, kind), 'removing');
    return;
  }
  self.made().delete(target);
  self._ask = null;
  self.hub()?.receipt?.([kind === 'agent' ? 'removed an agent link from' : 'removed a passlink from', self.dataset.name || 'this space']);
  self._focus = '[data-link-new]';
  await self.load();
})
