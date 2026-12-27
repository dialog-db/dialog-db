(self) => {
  const number = (name, fallback) => {
    const value = parseFloat(self.getAttribute(name));
    return Number.isFinite(value) ? value : fallback;
  };
  return {
    inset: number('inset', 16),
    deadZone: number('dead-zone', 4),
    dock: (self.getAttribute('dock') || 'edges') !== 'none',
    handle: self.getAttribute('handle') || '',
  };
}
