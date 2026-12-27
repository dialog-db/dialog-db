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
    const panels = new Map([['add-account','account'], ['share-link','share'],
      ['view-members','people'], ['connect-agent','tool'], ['connect-space','local']]);
    const fields = proposal.claim.claims?.[0]?.application?.predicate?.concept?.with || {};
    const publication = Object.values(fields).some(field =>
      ['xyz.tonk.publish/time','xyz.tonk.unpublish/time'].includes(field.the));
    const panel = publication ? 'public' : [...panels].find(([verb]) => Object.values(fields).some(field =>
      field.the === 'xyz.tonk.command.' + verb + '/time'))?.[1];
    if (panel) {
      const link = document.createElement('a');
      link.target = 'tonk-hub';
      const subject = publication && proposal.claim.claims[0].application.parameters?.space;
      link.setAttribute('href', '/?' + new URLSearchParams({space:subject || self.getAttribute('space'), panel}));
      self.append(link);
      link.click();
      link.remove();
      return;
    }
  }
  // Name this run, and stamp it with when it was run and which
  // command it is: that asks the branch's stack to keep its life on
  // this entity in `session:` (see `invocation` in this file), which
  // `follow` shows in the bar.
  const id = `urn:uuid:${crypto.randomUUID()}`;
  const claim = JSON.parse(JSON.stringify(proposal.claim));
  for (const entry of claim.claims || []) {
    const application = entry.application || {};
    const concept = ((application.predicate || {}).concept) || {};
    concept.with = {
      ...(concept.with || {}),
      'invoked-at': { the: 'xyz.tonk.command/invoked-at', as: 'Float' },
      'invoked-concept': { the: 'xyz.tonk.command/concept', as: 'Entity' },
    };
    application.parameters = {
      ...(application.parameters || {}),
      this: id,
      'invoked-at': Date.now(),
      'invoked-concept': proposal.command,
    };
  }
  const said = (proposal.display || []).map((segment) => segment.text).join(' ').trim()
    || proposal.input || 'command';
  self.report(said, { case: 'case:sent' });
  try {
    await window.tonk.transact(claim, { with: proposal.branch });
    self.remember(proposal);
  } catch (error) {
    console.error('<command-palette> run failed', error);
    self.report(said, { case: 'case:failed', why: 'it could not be sent' });
    return;
  }
  self.follow(said, id, proposal.branch);
}
