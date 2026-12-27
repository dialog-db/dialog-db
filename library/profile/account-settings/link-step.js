(self, step) => {
  const pane = self.querySelector('[data-link-approval]');
  if (!pane) return;
  self._linkStep = step;
  for (const section of pane.querySelectorAll('[data-link-step]')) section.hidden = section.dataset.linkStep !== step;
  const shown = pane.querySelector(`[data-link-step="${step}"]`);
  (shown?.querySelector(':scope > tonk-message') ?? shown?.querySelector('.fabb-task-title'))?.focus({ preventScroll: true });
}
