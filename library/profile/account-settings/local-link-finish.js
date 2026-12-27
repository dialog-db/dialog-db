(self, request) => {
  const described = self.localLink;
  if (!described) return;
  self.status('Publishing this space to your account…');
  self.api('/api/local-space-link/complete', { request: request.request, approval: request.approval, invite: request.invite, provisioned: request.provisioned }).then((response) => {
    const completion = response?.completion;
    if (!completion) { self.status('The publication receipt was not readable. Reload to retry.'); return; }
    self.localLinkReturn(described.callback, [['complete', completion], ['correlation', described.correlation]]);
  }, (error) => self.localLinkFail('Publication stopped', error));
}
