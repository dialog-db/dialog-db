(self, name) => {
  if (name.startsWith('data-space-') && name !== 'data-space-action') self.classify();
}
