(self) => {
  const field = self.querySelector('[data-agent-name]');
  if (!self.agentChosen() && !(field?.value ?? '').trim()) { field?.focus(); return; }
  self.agentStep('spaces');
}
