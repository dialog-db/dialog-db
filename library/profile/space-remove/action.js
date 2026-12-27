(self) => {
  const provider = (self.dataset.spaceProvider ?? '').trim();
  if (!provider) return (self.dataset.spaceFounded ?? '').trim() ? 'delete-local' : 'leave';
  return self.hasAttribute('data-space-owner') ? 'delete-hosted' : 'leave';
}
