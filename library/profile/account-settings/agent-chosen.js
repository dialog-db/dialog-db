(self) => {
  const options = self.querySelector('[data-agent-options]');
  if (!options || options.hidden) return '';
  return options.querySelector('input:checked')?.dataset.agentKey ?? '';
}
