(self, text, heading = 'not connected') => {
  self.querySelector('[data-agent-error]').setAttribute('heading', heading);
  self.text('[data-agent-error]', text);
  if (text) self.agentStep('error');
}
