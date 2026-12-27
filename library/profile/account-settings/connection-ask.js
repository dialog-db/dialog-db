(self, node, open) => {
  const id = node.dataset.connectionAsk ?? node.dataset.connectionAskFor;
  const row = self.querySelector(`[data-connection-id="${id}"]`);
  const ask = row?.querySelector('[data-connection-ask-for]');
  if (!ask) return;
  ask.hidden = !open;
  if (open) ask.querySelector('[data-ask-keep]')?.focus();
  else row.querySelector('[data-connection-ask]')?.focus();
}
