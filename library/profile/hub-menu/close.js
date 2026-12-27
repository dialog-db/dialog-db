(self, restoreFocus) => {
  self.setAttribute('open', 'false');
  if (self._viewportChanged) {
    window.removeEventListener('scroll', self._viewportChanged);
    window.removeEventListener('resize', self._viewportChanged);
    window.visualViewport?.removeEventListener('scroll', self._viewportChanged);
    window.visualViewport?.removeEventListener('resize', self._viewportChanged);
  }
  const trigger = self.opener();
  if (!trigger) return;
  trigger.setAttribute('aria-expanded', 'false');
  if (restoreFocus !== false) trigger.focus();
}
