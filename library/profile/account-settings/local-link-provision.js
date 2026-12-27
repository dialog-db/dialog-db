(self, request) => {
  const described = self.localLink;
  if (!described) return;
  self.status('Preparing this space for publication…');
  self.api('/api/local-space-link/provision', { request: request.request, approval: request.approval, consent: request.consent }).then((response) => {
    const provisioned = response?.provisioned;
    if (!provisioned) { self.status('The provisioning receipt was not readable.'); return; }
    self.localLinkReturn(described.callback, [['provisioned', provisioned], ['correlation', described.correlation]]);
  }, (error) => self.localLinkFail('Publication stopped', error));
}
