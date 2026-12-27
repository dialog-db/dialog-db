async (self) => {
  const repo = self.getAttribute('repo'), branch = self.getAttribute('branch') || 'main';
  if (!repo) return;
  const info = await self.api(`/api/repository/${encodeURIComponent(repo)}`).catch(() => null);
  if (!info || !self._bar || repo !== self.getAttribute('repo') || branch !== (self.getAttribute('branch') || 'main')) return;
  const local = !(info.body ?? info).branch?.[branch]?.upstream;
  if (local === self._local) return;
  self._local = local;
  const disc = self._bar.querySelector('.tonk-disc');
  if (disc) disc.outerHTML = self.disc();
}
