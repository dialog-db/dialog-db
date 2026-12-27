(self) => {
  const request = self.localLinkRequest();
  const described = self.localLink;
  if (!request || !described) return;
  self.status('Approving this local space…');
  self.api('/api/local-space-link/approve', { request: request.request }).then((response) => {
    const approval = response?.approval;
    if (!approval) { self.status('The approval response was not readable.'); return; }
    self.localLinkReturn(described.callback, [['approve', approval], ['correlation', described.correlation]]);
  }, (error) => self.localLinkFail('Could not approve this space', error));
}
