(self) => {
  const generation = String((Number(self.getAttribute('data-connections-generation')) || 0) + 1);
  if (!self.linked() || self.context().path !== '/settings' ||
      !self.querySelector('[data-connections-list]')) return;
  self.setAttribute('data-connections-generation', generation);
  const current = () => self.isConnected && self.getAttribute('data-connections-generation') === generation;
  const list = self.querySelector('[data-connections-list]');
  if (list) list.textContent = '';
  self.agentConnections = [];
  self.connectionsStatus('');
  self.api('/api/account/connections').then((groups) => {
    if (!current()) return;
    self.querySelector('[data-agent-connections]')?.removeAttribute('hidden');
    groups = (groups ?? []).filter((group) => !group.requestId && group.confirmed && !['revoked', 'expired'].includes(group.status));
    self.connectionsStatus('');
    self.agentConnections = groups;
    self.connectionsRender(groups);
  }, (error) => {
    if (!current()) return;
    const section = self.querySelector('[data-agent-connections]');
    if (section) section.hidden = error.status === 404;
    self.connectionsStatus('Connections didn’t load. Reopen account settings to try again.');
  });
}
