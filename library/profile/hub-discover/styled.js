(self) => {
  const page = self.closest('.hub-page[data-styling]');
  if (!page) return;
  const links = [...page.querySelectorAll(':scope > link[rel="stylesheet"]')];
  const reveal = () => {
    if (links.some((link) => !link.sheet && !link.__failed)) return;
    page.style.visibility = '';
    page.removeAttribute('data-styling');
  };
  for (const link of links) {
    if (link.sheet || link.__watched) continue;
    link.__watched = true;
    link.addEventListener('load', reveal);
    link.addEventListener('error', () => { link.__failed = true; reveal(); });
  }
  reveal();
}
