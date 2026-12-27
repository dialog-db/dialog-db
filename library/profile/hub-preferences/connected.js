async (self) => {
  if (self.hasAttribute('data-visit')) {
    // A direct link counts too. Wait until the repository resolves so a
    // missing space or a failed join doesn't become a recent visit.
    const display = self.nextElementSibling;
    const visit = () => {
      if (display?.dataset.state !== 'ready' || !self.isConnected) return;
      const subject = self.dataset.visit;
      if (!subject || display.getAttribute('entity') !== subject) return;
      if (window.__tonkVisitedSpace === subject) return;
      window.__tonkVisitedSpace = subject;
      self.save(subject, 'opened', 'Float', Date.now()).catch(error => {
        if (window.__tonkVisitedSpace === subject) delete window.__tonkVisitedSpace;
        console.warn('Could not save the space visit', error);
      });
    };
    if (display) {
      self._observer = new MutationObserver(visit);
      self._observer.observe(display, { attributes:true, attributeFilter:['data-state', 'entity'] });
      self._observer.observe(self, { attributes:true, attributeFilter:['data-visit'] });
      visit();
    }
    return;
  }
  delete window.__tonkVisitedSpace;
  const select = self.querySelector('[data-space-sort]');
  if (!select) return;
  const sheet = self.closest('[data-spaces-sheet]');
  const arrange = () => sheet.querySelector('hub-collection')?.arrange?.();
  const error = () => sheet.querySelector('[data-hub-live]').textContent = 'Couldn’t save the sort order.';
  select.onchange = async () => {
    self._changed = true;
    arrange();
    sheet.setAttribute('data-sorting', '');
    select.disabled = true;
    try { await self.save('tonk:hub', 'sort', 'Text', select.value); }
    catch (_) { error(); }
    finally {
      sheet.removeAttribute('data-sorting');
      select.disabled = Number(sheet.querySelector('[data-space-count]').textContent) < 2;
    }
  };
  try {
    await window.tonk.ready;
    const found = await window.tonk.query({ predicate: { with: {
      sort: { the:'xyz.tonk.hub/sort', as:'Text', cardinality:'one' },
    } }, terms: { this:'tonk:hub', sort:{ '?':{ name:'sort' } } } }, { with:'main@profile:tonk' });
    if (!self.isConnected || self._changed) return;
    select.value = (found.rows ?? found)[0]?.fields?.sort === 'recent' ? 'recent' : 'name';
    arrange();
  } catch (error) { console.warn('Could not read the hub sort order', error); }
}
