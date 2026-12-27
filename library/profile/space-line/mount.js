(self) => {
  if (window.__tonkHideFab) { self.hidden = true; return; }
  if (self._bar) return;
  self._pages = self.pages([]);
  self._open = null;
  self._trail = [];
  const repo = self.getAttribute('repo'), branch = self.getAttribute('branch') || 'main';
  self.innerHTML = `<ui-sync-status headless hidden></ui-sync-status><ui-space-name readonly hidden></ui-space-name><footer class="tonk tonk-path" aria-label="Tonk"></footer>`;
  self.querySelector('ui-sync-status').setAttribute('with', `${branch}@${repo}`);
  self.querySelector('ui-space-name').setAttribute('space', repo ?? '');
  self._bar = self.querySelector('footer');
  const off = self._off = [];
  const on = (target, type, handler, options) => { target.addEventListener(type, handler, options); off.push(() => target.removeEventListener(type, handler, options)); };
  const bar = self._bar;
  // The line's height, for the space above it to end where it starts.
  self._size = new ResizeObserver(() => document.documentElement.style.setProperty('--tonk-space-line', `${self.offsetHeight}px`));
  self._size.observe(self);
  // The name arrives and changes live; it is painted in place.
  self._name = new MutationObserver(() => {
    const name = self.spaceName();
    if (self._role === undefined && self._retries) self.load();
    const at = bar.querySelector('.tonk-path-name');
    if (!at) return;
    at.title = name;
    at.querySelector('.tonk-path-t').textContent = name;
  });
  self._name.observe(self.querySelector('ui-space-name'), { childList: true, subtree: true, characterData: true });
  // A page that is not a place of its own is still a link (to its
  // first subpage, for a new tab), but pressed here it opens its
  // subpages. Caught on the window, ahead of the guest's link relay.
  on(window, 'click', (event) => {
    const into = event.target instanceof Element && event.target.closest('a[data-into]');
    if (!into || !bar.contains(into) || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    event.stopPropagation();
    const page = self._pages.byKey.get(into.dataset.into);
    if (page) self.move([...self._trail, page], { keyboard: event.detail === 0 });
  }, true);
  on(bar, 'click', (event) => {
    const how = { keyboard: event.detail === 0 };
    const opener = event.target.closest('[data-open]');
    if (opener) return self.setOpen(self._open === opener.dataset.open ? null : opener.dataset.open, { ...how, restore: true });
    const into = event.target.closest('button[data-into]');
    if (into) {
      const page = self._pages.byKey.get(into.dataset.into);
      if (page) self.move([...self._trail, page], how);
      return;
    }
    if (event.target.closest('[data-back]')) return self.move(self._trail.slice(0, -1), how);
    // Going to a page closes the list; the page's own link navigates.
    if (event.target.closest('.tonk-path-go') && self._open) {
      self._open = null;
      self._trail = [];
      queueMicrotask(() => self.paint());
    }
  });
  on(bar, 'keydown', (event) => {
    const opener = event.target.closest('[data-open]');
    if (opener && !self._open && (event.key === 'ArrowUp' || event.key === 'ArrowDown')) {
      event.preventDefault();
      return self.setOpen(opener.dataset.open, { keyboard: true });
    }
    if (!self._open || !event.target.closest('#tonk-path-list')) return;
    const row = event.target.closest('.tonk-path-row');
    const into = row && (row.querySelector('.tonk-path-into') || row.querySelector('.tonk-path-go[data-into]'));
    if (event.key === 'ArrowRight' && into) {
      event.preventDefault();
      const page = self._pages.byKey.get(into.dataset.into);
      if (page) self.move([...self._trail, page], { keyboard: true });
      return;
    }
    if (event.key === 'ArrowLeft' && self._trail.length) {
      event.preventDefault();
      return self.move(self._trail.slice(0, -1), { keyboard: true });
    }
    if (event.target.matches('.tonk-path-into')) row.querySelector('.tonk-path-go').focus({ preventScroll: true });
    self.rows(event);
  });
  // The list closes on Escape (focus back on its step), on a press
  // outside it (a mouse on press, a finger on release, so a scroll that
  // starts outside doesn't close it; a press that started inside never
  // does), when focus leaves it, and when focus leaves this page for
  // the space's own frame.
  const within = (target) => target instanceof Node && bar.contains(target) && !!target.closest?.('#tonk-path-list, [data-open]');
  let startedInside = false;
  on(document, 'pointerdown', (event) => {
    startedInside = within(event.target);
    if (self._open && !startedInside && event.pointerType === 'mouse') self.setOpen(null);
  }, true);
  on(document, 'click', (event) => {
    if (self._open && !startedInside && !within(event.target)) self.setOpen(null);
    startedInside = false;
  }, true);
  on(document, 'keydown', (event) => {
    if (event.key === 'Escape' && !event.repeat && !event.defaultPrevented && self._open) {
      event.preventDefault();
      self.setOpen(null, { restore: true });
    }
  });
  on(document, 'focusin', (event) => { if (self._open && !within(event.target)) self.setOpen(null); });
  on(window, 'blur', () => { if (self._open) self.setOpen(null); });
  on(window, 'resize', () => self.place());
  self.paint();
  self.load();
}
