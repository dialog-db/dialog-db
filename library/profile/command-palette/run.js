async (self) => {
  const proposal = (self.__proposals || [])[self.__index];
  if (!proposal) return;
  if (!proposal.claim) {
    // Incomplete, or a listed value: take its completion and keep
    // typing. A listed value is taken even after a deletion, since
    // taking it is what choosing it means.
    if (proposal.listed) self.__complete = true;
    self.suggest();
    self.accept();
    return;
  }
  // Leave command mode first: a command's outcome may be the bar
  // opening one of its own panels (a site request).
  self.dismiss();
  // The profile's panel commands open the matching disclosure. A URL
  // can only select a panel, never authorize a change to access.
  if (proposal.branch === self.getAttribute('profile')) {
    const { command, record } = proposal.claim;
    const publication = [':space/publish', ':space/unpublish'].includes(command);
    const panel = publication ? 'public' : { ':account/add': 'account', ':space/share-link': 'share',
      ':space/view-members': 'people', ':agent/connect': 'tool', ':space/connect': 'local' }[command];
    if (panel) {
      const link = document.createElement('a');
      link.target = 'tonk-hub';
      const subject = publication && record?.space;
      link.setAttribute('href', '/?' + new URLSearchParams({space:subject || self.getAttribute('space'), panel}));
      self.append(link);
      link.click();
      link.remove();
      return;
    }
  }
  // Name this run and have it followed: that asks the branch's stack to keep its life on
  // this entity in `session:` (see `invocation` in this file), which
  // `follow` shows in the bar.
  const id = `urn:uuid:${crypto.randomUUID()}`;
  const said = (proposal.display || []).map((segment) => segment.text).join(' ').trim()
    || proposal.input || 'command';
  self.report(said, { case: 'case:sent' });
  try {
    await window.tonk.invoke(proposal.claim.command, proposal.claim.record,
      { this: id, with: proposal.branch, follow: true });
    self.remember(proposal);
  } catch (error) {
    console.error('<command-palette> run failed', error);
    self.report(said, { case: 'case:failed', why: 'it could not be sent' });
    return;
  }
  self.follow(said, id, proposal.branch);
}
