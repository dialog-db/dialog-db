// Send one of the element's events (`tree-explore`, `tree-open`,
// `tree-close`) from the hidden row of what it means, which the console view
// draws in the element and binds to the command: the command's entities are the
// row's, never the event's. A row the page has not drawn yet is waited for.
(self, type, detail) => {
  const explore = type === 'tree-explore';
  const find = () => {
    for (const row of self.querySelectorAll(explore ? '.tree-root-row' : '.tree-node-row')) {
      const { root, exploration, node } = row.dataset;
      if (explore ? root === detail.root : exploration === detail.exploration && node === detail.node) return row;
    }
    return null;
  };
  const send = (row) => row.dispatchEvent(new CustomEvent(type, {
    detail: { time: Date.now() },
    bubbles: true,
    composed: true,
  }));
  const row = find();
  if (row) {
    send(row);
    return;
  }
  const observer = new MutationObserver(() => {
    const row = find();
    if (!row) return;
    stop();
    send(row);
  });
  const late = setTimeout(() => {
    stop();
    console.warn(`<tree-inspector> ${type}: the page has no row of`, detail.root ?? detail.node);
    if (self.__tree?.pending.delete(detail.node)) self.schedule();
  }, 10000);
  const stop = () => {
    observer.disconnect();
    clearTimeout(late);
  };
  observer.observe(self, { childList: true, subtree: true, attributes: true, attributeFilter: ['data-root', 'data-exploration', 'data-node'] });
}
