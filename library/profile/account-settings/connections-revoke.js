(self, button) => {
  if (button.disabled || button.getAttribute('aria-disabled') === 'true') return;
  const id = button.dataset.connectionRevoke ?? '';
  if (!/^[0-9a-f]{64}$/.test(id)) return;
  self.hold(button, 'removing');
  const record = (self.agentConnections ?? []).find((saved) => saved.id === id);
  const apps = (record?.installations ?? []).map((installation) => installation.name).join(', ') || 'Name unavailable';
  const row = button.closest('[data-connection-id]');
  const next = row?.nextElementSibling?.dataset?.connectionId;
  const failed = () => {
    self.release(button);
    const ask = row?.querySelector('[data-connection-ask-for]');
    if (!ask) return;
    const sentence = `Couldn’t remove ${apps} bot, so ${apps} still has its access.`;
    ask.querySelector('p').textContent = sentence;
    ask.setAttribute('aria-label', sentence);
    button.textContent = 'try again';
    button.dataset.idle = 'try again';
    ask.hidden = false;
    button.focus();
  };
  const generation = self.getAttribute('data-connections-generation');
  const current = () => self.isConnected && self.getAttribute('data-connections-generation') === generation;
  self.api(`/api/account/connections/${id}/revoke`, {}).then((group) => {
    if (!current()) return;
    if (!group || group.id !== id) { failed(); return; }
    self.agentConnections = (self.agentConnections ?? []).map(saved => saved.id === id ? group : saved);
    self.connectionsRender(self.agentConnections);
    if (group.targets.every((target) => target.acknowledged)) {
      const apps = (group.installations ?? []).map((installation) => installation.name).join(', ');
      self.receipt(['removed', apps || 'an agent', `bot from ${group.spaceName || 'a space'}`]);
    }
    const count = group.targets.filter((target) => target.acknowledged).length;
    if (count !== group.targets.length) {
      // Part of it went: the row says so, and its button tries again.
      self.querySelector(`[data-connection-id="${id}"] [data-connection-ask]`)?.focus();
      return;
    }
    // Focus goes to the next row, or to the section when none is left.
    const after = next && self.querySelector(`[data-connection-id="${next}"] [data-connection-ask]`);
    (after || self.querySelector('[data-sign-out-open]'))?.focus();
  }, () => {
    if (!current()) return;
    failed();
  });
}
