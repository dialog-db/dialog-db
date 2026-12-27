async (self, button) => {
  const status = document.querySelector('[data-contacts-status]');
  const viaLink = button.dataset.agentLink === 'true';
  if (button.dataset.confirming !== 'true') {
    button.dataset.confirming = 'true';
    button.textContent = 'confirm revoke';
    // A share link's grant is revoked by the agent itself, whose key
    // only the passkey opens. The link stays usable either way.
    if (status) status.textContent = 'Remove access to ' + button.closest('.access-row').querySelector('a').textContent +
      '? Anyone relying on this grant may also lose access.' + (viaLink ? ' You’ll need your passkey. The original passlink stays active.' : '');
    const cancel = document.createElement('button');
    cancel.type = 'button';
    cancel.className = 'hub-btn';
    cancel.textContent = 'Cancel';
    cancel.onclick = () => self.agentsRender(self._agents);
    button.before(cancel);
    return;
  }
  button.disabled = true;
  button.textContent = 'revoking…';
  const agent = button.dataset.agentRevoke;
  const space = button.dataset.agentSpace;
  try {
    const origin = window.tonk?.context?.origin ?? window.location.origin;
    const response = await fetch(`${origin}/api/agents/${encodeURIComponent(agent)}/revoke`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ space }),
    });
    if (!response.ok) { const error = new Error(await response.text()); error.status = response.status; throw error; }
    const answer = await response.json().catch(() => null);
    if (answer?.pending) {
      button.textContent = 'waiting for passkey…';
      if (status) status.textContent = 'Use your passkey to finish revoking the access.';
      self.agentsWatch(agent, space, Date.now());
      return;
    }
    await self.agents();
    if (status) status.textContent = 'Access revoked. Enforcement may take a moment. Previously read data remains available.';
  } catch (error) {
    button.disabled = false;
    button.dataset.confirming = '';
    button.textContent = 'retry revoke';
    if (status) status.textContent = 'The revocation could not be confirmed. Try again.';
  }
}
