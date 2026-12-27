(self, text) => {
  const node = self.querySelector('[data-connections-status]');
  if (node && node.textContent !== text) node.textContent = text;
  if (node) node.hidden = !text;
}
