async (self, button) => {
  await self.act(button, 'copying', async () => {
    const url = self.closest('.hub-row')?.querySelector('.hub-launch')?.getAttribute('href');
    const view = self._views?.find(item => item.path === self._linkView);
    if (!url || !view) return;
    const address = new URL(url.replace(/\/$/, '') + (view.path === '/' ? '' : view.path), window.tonk?.context?.origin ?? window.location.origin).href;
    try {
      await navigator.clipboard.writeText(address);
      self.chooseLink(null, '[data-link-new]');
      self.hub()?.note?.(`Copied the link to ${view.name}.`);
    } catch (_) {
      self._manualView = address;
      self._error = 'Select the address and copy it.';
      self.render();
    }
  });
}
