async (self, s) => {
  const email = self.querySelector('[name=email]').value.trim();
  if (!s.account || !s.canInvite || self.gate()) throw new Error();
  if (email !== s.email) {
    s.email = email;
    s.id = Array.from(crypto.getRandomValues(new Uint8Array(32)), n => n.toString(16).padStart(2,'0')).join('');
  }
  const { active: branch } = await s.api('/api/profiles');
  if (!branch || self._session !== s) throw new Error();
  const base = '/api/repository/profile:tonk/branch/' + encodeURIComponent(branch);
  const request = 'request:' + crypto.randomUUID();
  const field = (the, as) => ({ the, as, cardinality:'one' });
  const fields = Object.fromEntries(['id','email','account','space'].map(key =>
    [key,field('xyz.tonk.send-email-invitation/' + key, ['id','email'].includes(key) ? 'Text' : 'Entity')]));
  self.draw();
  await s.api(base + '/transact', {claims:[{op:'assert',application:{
    predicate:{kind:'transient',concept:{with:fields}},
    parameters:{this:request,id:s.id,email,account:s.account,space:s.subject}
  }}]});
  const deadline = Date.now() + 60000;
  while (s === self._session && Date.now() < deadline) {
    const result = await s.api(base + '/query', {
      predicate:{with:{state:field('xyz.tonk.email-invitation-status/state','Text'), message:field('xyz.tonk.email-invitation-status/message','Text')}},
      terms:{this:request,state:{'?':{name:'state'}},message:{'?':{name:'message'}}}
    });
    const outcome = result[0]?.fields;
    if (outcome?.state === 'sent') {
      s.links._rows = null;
      s.message = 'Invitation sent to ' + email + '. They’ll appear here when they join.';
      s.panel = 'people';
      s.email = '';
      return;
    }
    if (outcome?.state === 'failed') {
      s.refusal = outcome.message;
      throw new Error();
    }
    await new Promise(resolve => setTimeout(resolve, 500));
  }
  throw new Error();
}
