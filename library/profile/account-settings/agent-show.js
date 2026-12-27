(self) => {
  const request = self.agentRequest();
  if (!request) return false;
  self.pane('agent');
  if (!self.linked() || self.getAttribute('data-agent-shown') === request) return true;
  self.setAttribute('data-agent-shown', request);
  self.agentStep('agent');
  self.api(`/api/agent/request/${encodeURIComponent(request)}`).then((described) => {
    const client = described?.client_name || 'an app';
    const host = described?.redirect_host || described?.redirect_uri || '';
    self._agentClient = client;
    self.agentStep('agent');
    self.text('[data-agent-request-intro]', `${client} wants to use Tonk as you, through an agent of its own.`);
    self.text('[data-agent-client]', client);
    self.text('[data-agent-host]', host);
    self.text('[data-agent-returning]', `The agent is connected. Taking you back to ${client}.`);
    const name = self.querySelector('[data-agent-name]');
    if (name && !name.value) name.value = client;
    const loopback = host === 'localhost' || host === '[::1]' || /^127\./.test(host);
    const warning = self.querySelector('[data-agent-warning]');
    if (warning) {
      warning.textContent = loopback ? `${host} is this computer. Approve only if you just started ${client} here yourself.` : '';
      warning.hidden = !loopback;
    }
    self.agentChoices(described?.agents ?? []);
    const next = self.querySelector('[data-agent-next]');
    if (next) next.disabled = false;
    self.agentSpaces(described?.spaces);
  }, (error) => {
    if (error.status === 404 || error.status === 410) {
      self.agentError('Nothing was granted. Start connecting again from your app.', 'this request expired');
    } else {
      self.agentError(`This request can't be answered: ${self.agentReason(error)}`);
    }
  });
  return true;
}
