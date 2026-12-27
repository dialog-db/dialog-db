(self, left, top, edge) => {
  const at = self.snap(left, top, edge);
  self.place(at.left, at.top);
  if (at.edge) self.setAttribute('docked', at.edge);
  else self.removeAttribute('docked');
  self.setAttribute('left', String(Math.round(at.left)));
  self.setAttribute('top', String(Math.round(at.top)));
  return at;
}
