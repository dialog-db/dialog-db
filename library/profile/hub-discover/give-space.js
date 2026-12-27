async (self, agent, space, name, access) => {
  if (self._granting || !['read','write','share'].includes(access)) return;
  self._granting = agent.key;
  const status = document.querySelector('[data-contacts-status]');
  status.textContent = '';
  self.agentsRender(self._agents);
  try {
    const field = (key,as) => ({the:'xyz.tonk.invite-agent/' + key, as, cardinality:'one'});
    await window.tonk.transact({claims:[{op:'assert',application:{
      predicate:{kind:'transient',concept:{with:{
        agent:field('agent','Entity'),space:field('space','Entity'),access:field('access','Text')
      }}},parameters:{this:'request:' + crypto.randomUUID(),agent:agent.did,space,access}
    }}]}, {with:'main@profile:tonk'});
    for (let i=0; i<30 && self.isConnected; i++) {
      await new Promise(resolve => setTimeout(resolve,1000));
      await self.agents();
      if (self._agents.find(a => a.key === agent.key)?.spaces.some(item => (item.subject === space || item.key === space) && item.access === access)) {
        status.textContent = (agent.name || 'The agent') + ' now has access to ' + name + '.';
        return;
      }
    }
    throw new Error();
  } catch (_) {
    status.textContent = 'Couldn’t confirm access to ' + name + '. Check the space and your sharing permissions.';
  } finally {
    self._granting = false;
    const give = document.querySelector('[data-give-access]');
    if (give) {
      give.disabled = false;
      give.textContent = 'Give access';
      give.removeAttribute('aria-busy');
    }
  }
}
