async (self, agent, space, started) => {
  const status = document.querySelector('[data-contacts-status]');
  const again = () => setTimeout(() => self.agentsWatch(agent, space, started), 1500);
  let agents;
  try {
    const origin = window.tonk?.context?.origin ?? window.location.origin;
    const response = await fetch(`${origin}/api/agents`);
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    agents = await response.json();
  } catch { if (Date.now() - started < 4 * 60 * 1000) again(); return; }
  if (!self.isConnected || !Array.isArray(agents)) return;
  const held = agents.find((each) => each.key === agent)?.spaces?.find((each) => each.subject === space);
  const state = held?.removal?.state;
  if (status) status.textContent = '';
  self.agentsRender(agents);
  if (!held) {
    if (status) status.textContent = 'Access revoked. The access service refuses the agent’s grants for that space; a session already open may keep reading for a few minutes. The passlink still works for whoever has it.';
  } else if (state === 'failed') {
    // agentsRender has said why; the row offers to retry.
  } else if ((state === 'pending' || state === 'working') && Date.now() - started < 4 * 60 * 1000) {
    if (status) status.textContent = state === 'working' ? 'Revoking the agent’s access…' : 'Use your passkey to finish revoking the access. If you closed the prompt, press revoke again.';
    again();
  } else if (status) {
    status.textContent = 'The revocation did not finish, so the access is still listed. Try again.';
  }
}
