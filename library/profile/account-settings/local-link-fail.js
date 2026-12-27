(self, stage, error) => {
  const reason = self.agentReason(error);
  const status = Number(error?.status) || 0;
  const refused = status >= 400 && status < 500 && status !== 408 && status !== 429;
  self.removeAttribute('data-local-link-finishing');
  if (!refused) { self.status(`${stage}: ${reason}. Reload to retry.`); return; }
  self.status(`${stage}: ${reason}`);
  const described = self.localLink;
  if (described) self.localLinkReturn(described.callback, [['deny', `${stage.toLowerCase()}: ${reason}`], ['correlation', described.correlation]]);
}
