(self, row, section) => {
  for (const button of row.querySelectorAll('[data-section]')) {
    button.setAttribute('aria-pressed', String(section === button.dataset.section));
  }
  const links = row.querySelector('space-links');
  links.hidden = section !== 'sharing';
  row.querySelector('space-actions').hidden = section !== 'settings';
  const access = row.querySelector('space-access');
  access.hidden = section === 'settings';
  access.dataset.section = section;
  row.querySelector('personal-link')?.refreshLink?.();
  if (!links.hidden) links.opened?.();
  if (access._busy) access._switch = true;
  else if (access._session?.ready) access.showSection();
}
