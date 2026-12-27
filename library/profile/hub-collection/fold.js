(self, row, open) => {
  const toggle = row.querySelector('.hub-toggle');
  const body = row.querySelector('.hub-body');
  if (open) row.setAttribute('data-open', ''); else row.removeAttribute('data-open');
  toggle?.setAttribute('aria-expanded', String(open));
  if (body) body.inert = !open;
  const label = open ? 'Collapse' : 'Manage';
  toggle.querySelector('[data-manage-label]').textContent = label;
  toggle.setAttribute('aria-label', label + ' ' + row.querySelector('.hub-name').textContent);
  if (open) {
    const target = row.querySelector('space-access')._requested;
    self.section(row, target && target !== 'people' ? 'sharing' : 'members');
  }
  row.querySelector('space-access')?.expandRow?.(open);
  if (!open) row.querySelector('personal-link')?.refreshLink?.();
}
