async (self, action) => {
  const state = self._state;
  if (!state || state.busy) return;
  const background = action === 'sync';
  if (background && (state.panel || document.hidden)) { self.schedule(); return; }
  state.busy = true;
  clearTimeout(self._timer);
  // A pending admission may change the reviewed counts. Do not show
  // a confirmation against a snapshot that is being replaced.
  if (background) {
    for (const button of self.querySelectorAll('[data-personal]')) button.disabled = true;
    if (state.data.pending) self.notice('Confirming access…');
  } else {
    state.panel = '';
    self.innerHTML = '<p class="hub-note" role="status">Checking your invite link…</p>';
    if (action.rotate) self.notice('Finishing outstanding requests and replacing the link…');
  }
  try {
    const api = state.session.api;
    const account = state.session.account || (await api('/api/identity/root')).rootDid;
    const {active} = await api('/api/profiles');
    if (!active || !account) throw new Error();
    if (self._state !== state) return;
    const base = '/api/repository/profile:tonk/branch/' + encodeURIComponent(active);
    const id = 'request:' + crypto.randomUUID();
    const field = (name, as='Text') => ({the:'xyz.tonk.personal-invite/'+name,as,cardinality:'one'});
    const request = JSON.stringify({op:'manage',space:state.session.subject,action});
    await api(base+'/transact',{claims:[{op:'assert',application:{
      predicate:{kind:'transient',concept:{with:{request:field('request'),account:field('account','Entity')}}},
      parameters:{this:id,request,account}
    }}]});
    for (let i=0;i<120 && self._state === state;i++) {
      const rows = await api(base+'/query',{predicate:{with:{answer:field('answer')}},
        terms:{this:id,answer:{'?':{name:'answer'}}}});
      if (!rows.length) { await new Promise(resolve=>setTimeout(resolve,500)); continue; }
      if (self._state !== state) return;
      const data = JSON.parse(rows[0].fields.answer);
      if (data.state === 'error') throw Object.assign(new Error(), {status:data.status});
      const changed = JSON.stringify(state.data) !== JSON.stringify(data);
      state.data = data;
      if (!background || changed) self.paint();
      if (action.rotate) self.notice('Link replaced. Copy the new link to share it.');
      else if (action.create) self.notice('Your link is ready.');
      return;
    }
    throw new Error();
  } catch (error) {
    if (self._state !== state) return;
    state.data = null;
    self.paint();
    self.notice(error.status === 403 ? 'This account can’t manage this link.' :
      'Couldn’t confirm link status. Check again before sharing.');
  } finally {
    state.busy = false;
    if (self._state === state) {
      for (const button of self.querySelectorAll('[data-personal]')) button.disabled = false;
      self.schedule();
    }
  }
}
