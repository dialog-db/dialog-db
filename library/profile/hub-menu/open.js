(self) => {
  self.setAttribute('open', 'true');
  const trigger = self.opener();
  if (trigger) {
    trigger.setAttribute('aria-expanded', 'true');
    self.place(trigger);
  }
  self._viewportChanged ??= () => self.close(false);
  window.addEventListener('scroll', self._viewportChanged, { passive: true });
  window.addEventListener('resize', self._viewportChanged);
  window.visualViewport?.addEventListener('scroll', self._viewportChanged, { passive: true });
  window.visualViewport?.addEventListener('resize', self._viewportChanged);
  self.move(1);
}
