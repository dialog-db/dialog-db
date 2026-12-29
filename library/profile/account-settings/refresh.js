(self) => {
  const target = self.ceremonyTarget();
  const progress = self.querySelector('tonk-display[model="xyz.tonk.ceremony/status"]');
  if (progress && progress.getAttribute('entity') !== target) {
    self.status('');
    self.removeAttribute('data-ceremony');
    self.removeAttribute('data-ceremony-state');
    self.removeAttribute('data-passkey-requested');
    progress.setAttribute('entity', target);
  }
  if (self.localLinkShow()) return;
  if (self.viaShow()) return;
  if (self.agentShow()) return;
  // A device's request comes back here answered (the device's
  // callback sends the browser back with ?link=): what happened.
  const outcome = self.linkOutcome();
  if (outcome) {
    // The worker sends the browser back with the device's name; the
    // request's own parameters are gone by now.
    const name = (new URLSearchParams(self.context().search).get('name') ?? '').trim();
    self.text('[data-link-connected-name]', name || 'The device');
    self.pane('link');
    self.linkStep(outcome);
    return;
  }
  const request = self.linkRequest();
  if (!request) {
    self.pane('account');
    if (self.context().hash === '#delete-account') self.openDelete();
    self.connectionsRefresh();
    self.focusName?.();
    return;
  }
  self.text('[data-link-name]', request.name);
  self.text('[data-link-connected-name]', request.name || 'The device');
  if (!self._linkShown) { self._linkShown = true; self.linkStep('ask'); }
  const approve = self.querySelector('[data-link-approve]');
  if (approve) {
    approve.dataset.audience = request.audience;
    approve.dataset.callback = self.base58(request.callback);
    approve.dataset.name = request.name;
    approve.dataset.expectedAccount = request.expectedAccount ?? '';
  }
  self.pane('link');
}
