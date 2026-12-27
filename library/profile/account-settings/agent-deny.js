(self) => {
  const request = self.agentRequest();
  if (!request) return;
  for (const button of self.querySelectorAll('[data-agent-panel]:not([hidden]) button')) button.disabled = true;
  self.api('/api/agent/deny', { request }).then((response) => {
    window.tonk?.navigate?.(response.redirect);
  }).catch((error) => self.agentError(self.agentReason(error)));
}
