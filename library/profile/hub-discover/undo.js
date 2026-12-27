async (self) => {
  const pending = self._undo;
  const sheet = self.querySelector('[data-spaces-sheet]');
  const button = sheet?.querySelector('[data-hub-undo]');
  if (!pending || !button || button.getAttribute('aria-disabled') === 'true') return;
  const done = self.waiting(button, pending.again ? (pending.wait || 'trying') : 'undoing');
  try {
    await pending.run();
    done();
    if (pending.again) return;
    self.receipt(['undid:', ...pending.words]);
    sheet.querySelector('[data-hub-receipt]')?.focus();
  } catch (_) {
    done();
    if (pending.again) return;
    self.fail('Couldn’t undo that, so the change stays.', pending.run, 'undoing');
    self._undo = pending;
  }
}
