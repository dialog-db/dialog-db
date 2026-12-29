(self) => {
  self.deal();
  self.previews();
  self.count();
  self.words();
  self.transfers();
  if (!self.__unfolding) {
    self.__unfolding = true;
    self.addEventListener('click', async (event) => {
      const section = event.target.closest('button[data-section]');
      if (section) {
        self.section(section.closest('.hub-row'), section.dataset.section);
        return;
      }
      const pin = event.target.closest('[data-space-pin]');
      if (pin) {
        const row = pin.closest('.space-card');
        const sheet = self.closest('[data-spaces-sheet]');
        if (pin.hasAttribute('aria-busy')) return;
        pin.setAttribute('aria-busy', 'true');
        try {
          await sheet.querySelector('hub-preferences').save(row.dataset.spaceSubject, 'pinned', 'Boolean', !row.hasAttribute('data-pinned'));
        } catch (_) { sheet.querySelector('[data-hub-live]').textContent = 'Couldn’t save the pin.'; }
        finally { pin.removeAttribute('aria-busy'); }
        return;
      }
      const toggle = event.target?.closest?.('.hub-toggle');
      if (!toggle || !self.contains(toggle)) return;
      const row = toggle.closest('.hub-row');
      // `detail` is 0 for a press from the keyboard
      self.unfold(row, !row.hasAttribute('data-open'), event.detail === 0);
    });
    self.addEventListener('keydown', (event) => {
      if (event.key !== 'Escape' || event.defaultPrevented) return;
      if (event.repeat) { event.preventDefault(); return; }
      const row = self.querySelector('.hub-row[data-open]');
      if (!row || event.target?.closest?.('hub-menu, tonk-dialog, hub-row-task')) return;
      event.preventDefault();
      self.unfold(row, false, true);
      row.querySelector('.hub-toggle')?.focus();
    });
  }
  self.details();
  self._observer?.disconnect();
  const observer = new MutationObserver(() => { self.deal(); self.previews(); self.count(); self.words(); self.details(); self.transfers(); });
  for (const el of document.querySelectorAll('account-settings, tonk-display[model="xyz.tonk.account/linking"]')) {
    observer.observe(el, { attributes: true, attributeFilter: ['data-state','data-linked'] });
  }
  observer.observe(self, { childList: true, subtree: true, attributes: true,
    characterData: true, attributeFilter: ['data-space-subject', 'data-space-thumbnail', 'data-sync-case', 'data-pinned', 'data-opened'] });
  self._observer = observer;
}
