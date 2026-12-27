(self) => {
  const selected = [...self.querySelectorAll('[data-agent-spaces] input:checked:not([data-access="none"])')];
  const count = selected.length;
  const labels = selected.map(input => input.closest('[data-key]').querySelector('.fabb-reach-name').textContent + ' (' + input.dataset.access + ')');
  self.text('[data-agent-summary]', count ? 'New access · ' + labels.join(', ') : self.agentChosen() ? 'Existing access stays the same.' : 'Only its own space.');
  const zero = self.agentChosen() ? 'reconnect agent' : 'connect to its own space';
  self.text('[data-agent-approve]', count ? `connect to ${count} ${count === 1 ? 'space' : 'spaces'}` : zero);
}
