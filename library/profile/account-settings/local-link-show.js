(self) => {
  const request = self.localLinkRequest();
  if (!request) return false;
  self.pane('local-link');
  if (self.getAttribute('data-local-link-shown') !== request.request) {
    self.setAttribute('data-local-link-shown', request.request);
    self.api('/api/local-space-link/describe', { request: request.request }).then((described) => {
      self.localLink = described;
      self.text('[data-local-link-name]', described.name);
      self.text('[data-local-link-did]', described.subject ?? 'unreadable request');
      self.localLinkContinue(request);
    }, () => { self.text('[data-local-link-did]', 'unreadable request'); });
  }
  return true;
}
