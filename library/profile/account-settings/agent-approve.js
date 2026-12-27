(self) => {
  const request = self.agentRequest();
  if (!request || self._agentAsked === request) return;
  const name = (self.querySelector('[data-agent-name]')?.value ?? '').trim();
  const agent = self.agentChosen();
  const spaces = [...self.querySelectorAll('[data-agent-spaces] [data-key]')]
    .map((row) => ({ key: row.dataset.key, access: row.querySelector('input:checked')?.dataset.access }))
    .filter((space) => ['read', 'write', 'share'].includes(space.access));
  self.querySelector('[data-agent-cancelled]').hidden = true;
  self._agentAsked = request;
  self._agentReusing = Boolean(agent);
  self._agentSpaces = spaces.length;
  self.agentStep('working');
  self.agentPhase('passkey', spaces.length);
  // The worker asks this page's top document for the passkey; the
  // ceremony row reports how it goes, and the top page goes on to
  // the app's callback when it is done.
  const ask = agent ? { agent, spaces, request } : { name, spaces, request };
  self.api('/api/agent/session', ask).catch((error) => self.agentError(self.agentReason(error)));
}
