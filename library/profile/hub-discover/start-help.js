(self, toggle, open) => {
  const fold = toggle.closest('[data-fold]');
  fold.toggleAttribute('data-open', open);
  toggle.setAttribute('aria-expanded', String(open));
  fold.querySelector(':scope > .hub-fold').inert = !open;
}
