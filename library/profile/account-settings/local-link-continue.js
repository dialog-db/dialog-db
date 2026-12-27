(self, request) => {
  if (!(request.approval && request.invite) || self.hasAttribute('data-local-link-finishing')) return;
  self.setAttribute('data-local-link-finishing', '');
  if (request.provisioned) self.localLinkFinish(request);
  else if (request.consent) self.localLinkProvision(request);
}
