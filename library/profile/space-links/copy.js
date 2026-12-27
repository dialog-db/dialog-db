async (self, button) => {
  const target = button.dataset.linkCopy;
  const url = self.made().get(target);
  if (!url) return;
  const row = (self._rows ?? []).find((each) => each.target === target) ?? {};
  const what = `the ${self.linkName(row)} for ${self.dataset.name || 'this space'}`;
  try {
    await navigator.clipboard.writeText(url);
  } catch (_) {
    self._whole = target;
    self._focus = `[data-link-copy="${target}"]`;
    self.render();
    self.hub()?.note?.(`Couldn’t copy ${what}. Select it below and copy it by hand.`);
    return;
  }
  button.setAttribute('data-copied', '');
  const live = self.closest('[data-spaces-sheet]')?.querySelector('[data-hub-live]');
  if (live) live.textContent = `copied ${what}`;
  clearTimeout(button._copied);
  button._copied = setTimeout(() => button.removeAttribute('data-copied'), 1500);
}
