(self) => {
  const before = self.__href;
  const now = self.location().href;
  if (!before || !now || now === before) return;
  // Only the fragment: a route change replaces this page's view.
  if (now.split('#')[0] !== before.split('#')[0]) return;
  self.mount();
}
