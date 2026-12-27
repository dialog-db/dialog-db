(self, left, top, edge) => {
  const { inset, dock } = self.options();
  const rect = self.getBoundingClientRect();
  const vw = window.innerWidth;
  const vh = window.innerHeight;
  let x = Math.max(inset, Math.min(left, vw - rect.width - inset));
  let y = Math.max(inset, Math.min(top, vh - rect.height - inset));
  if (!dock) return { left: x, top: y, edge: null };
  if (!edge) {
    const distances = [
      ['left', x], ['right', vw - (x + rect.width)],
      ['top', y], ['bottom', vh - (y + rect.height)],
    ];
    let nearest = distances[0];
    for (const candidate of distances) if (candidate[1] < nearest[1]) nearest = candidate;
    edge = nearest[0];
  }
  if (edge === 'left') x = inset;
  else if (edge === 'right') x = vw - rect.width - inset;
  else if (edge === 'top') y = inset;
  else if (edge === 'bottom') y = vh - rect.height - inset;
  return { left: Math.max(inset, x), top: Math.max(inset, y), edge };
}
