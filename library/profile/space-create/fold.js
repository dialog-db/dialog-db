(self) => {
  const form = self.querySelector('form[data-space-create-form]');
  if (!form || self.hasAttribute('busy')) return;
  form.hidden = true;
  // `new space` shows again once the row is hidden; focus it then,
  // never leaving focus on the page.
  const starter = self.closest('hub-discover')?.querySelector('[data-start-create]');
  const opener = starter?.getClientRects().length ? starter : self.querySelector('[data-new-space]');
  opener?.focus();
  if (opener && document.activeElement !== opener) requestAnimationFrame(() => opener.focus());
}
