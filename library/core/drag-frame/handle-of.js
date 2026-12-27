(self, target) => {
  const selector = self.options().handle;
  if (!selector) return self;
  const part = target?.closest?.(selector);
  return part && self.contains(part) ? part : null;
}
