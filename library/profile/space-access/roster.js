async (self, active, session = active) => {
  // A recipient can join while this Hub is open. Read their latest roster claims,
  // falling back to the local replica when the service is slow or offline.
  session.stale = false;
  if (!session.local) {
    try {
      const origin = window.tonk.context.origin;
      const response = await fetch(origin + '/api/repository/' + encodeURIComponent(session.subject) + '/branch/main/sync/pull',
        {method:'POST', headers:{'content-type':'application/json'}, body:'{}', signal:AbortSignal.timeout(4000)});
      session.stale = !response.ok;
    } catch (_) { session.stale = true; }
    if (active !== self._session) return;
  }
  const [members, provenance, tools, agents, identity, invites] = await Promise.all([
    session.query({
      member: ['xyz.tonk.membership/member', 'Entity'],
      name: ['xyz.tonk.membership/name', 'Text', true],
      role: ['xyz.tonk.membership/role', 'Entity', true],
      invitation: ['xyz.tonk.membership/invitation', 'Entity', true]
    }),
    session.query({ inviter: ['xyz.tonk.invitation/inviter', 'Entity'] }).catch(() => []),
    session.api('/api/account/connections').catch(() => null),
    session.api('/api/agents').catch(() => null),
    session.api('/api/identity/root').catch(() => null),
    session.admin ? session.api('/api/repository/' + encodeURIComponent(session.subject) + '/invites').catch(() => []) : []
  ]);
  const scoped = invites.filter(invite => invite.kind === 'scoped' && invite.status === 'active');
  session.hasScoped = scoped.length > 0;
  // The recipient pushes the membership on a later sync tick. Retry
  // only unmatched scoped invitations, never poll a settled directory.
  session.pendingJoin = scoped.some(invite =>
    !members.some(row => row.fields.invitation === invite.invitation));
  if (session === active && session.pendingJoin && !session.local) {
    const idle = () => self._session === session && session.recheck === retry &&
      !self._busy && session.panel === 'people' && self.dataset.section === 'members' &&
      !session.search && !self.contains(document.activeElement);
    const retry = async (delay = 3000) => {
      if (!idle()) return;
      const refreshed = {...session};
      try { await self.roster(session, refreshed); } catch (_) { refreshed.stale = true; }
      if (!idle()) return;
      if (!refreshed.stale) {
        const changed = session.stale || JSON.stringify(session.members) !== JSON.stringify(refreshed.members);
        session.members = refreshed.members;
        session.stale = false;
        if (changed) self.draw();
        if (!refreshed.pendingJoin) return;
      }
      if (delay < 24000) setTimeout(() => retry(delay * 2), delay * 2);
    };
    session.recheck = retry;
    setTimeout(retry, 3000);
  }
  session.account = identity?.rootDid;
  const inviters = new Map(provenance.map(row => [row.this, row.fields.inviter]));
  session.members = members.map(({fields: m}) => ({
    id: m.member, name: m.name || m.member, parent: inviters.get(m.invitation),
    role: ({'tonk:founder':'Owner','tonk:admin':'Share'})[m.role] || 'Member'
  })).sort((a,b) => Number(b.id === session.account) - Number(a.id === session.account) || a.name.localeCompare(b.name));
  session.agents = [];
  session.incomplete = !tools || !agents;
  for (const agent of agents || []) {
    const grant = agent.spaces.find(item => item.subject === session.subject || item.key === session.subject);
    if (grant) session.agents.push({name:agent.name || 'Unnamed agent', role:grant.access});
  }
  for (const tool of tools || []) {
    if (tool.subject === session.subject && ['active','partial'].includes(tool.status))
      session.agents.push({name:tool.label || 'Connected tool',role:'Tool'});
  }
}
