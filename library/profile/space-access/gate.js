(self) => {
  if (document.querySelector('account-settings')?.unlinked?.()) return 'account';
  if (document.querySelector('[data-account-status="case:registered"]')) return 'email';
  if (self._session?.local) return 'local';
  return '';
}
