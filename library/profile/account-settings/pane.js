(self, name) => {
  for (const pane of self.querySelectorAll('[data-pane]')) pane.hidden = pane.dataset.pane !== name;
  if (self.getAttribute('data-pane') !== name) self.setAttribute('data-pane', name);
}
