(self, subject, invites, members, connections) => {
  const roster = (members ?? []).map((row) => row.fields ?? {});
  const usedBy = (invite) => !members || !invite.invitation ? null
    : [...new Set(roster.filter((m) => m.invitation === invite.invitation)
        .map((m) => (m.name ?? '').trim() || `member ${String(m.member).slice(-6)}`))];
  const rows = [];
  for (const invite of invites.filter((row) => row.status === 'active')) {
    if (invite.kind === 'scoped') {
      const named = roster.find((m) => m.member === invite.recipientRoot)?.name?.trim();
      const used = usedBy(invite);
      rows.push({ kind: 'scoped', target: invite.targetCid, who: named || (used?.length === 1 ? used[0] : 'account …' + String(invite.recipientRoot).slice(-8)), used });
    } else {
      rows.push({ kind: 'open', default: invite.isDefault === true, target: invite.targetCid, role: invite.role ?? 'write', until: invite.expiresAt, used: usedBy(invite) });
    }
  }
  rows.sort((a, b) => (b.default ? 1 : 0) - (a.default ? 1 : 0));
  for (const agent of connections) {
    if (agent.subject !== subject || !['active', 'partial'].includes(agent.status)) continue;
    rows.push({ kind: 'agent', target: agent.id, who: agent.label || 'an agent',
      until: agent.expiresAt, used: (agent.installations ?? []).map((i) => i.name) });
  }
  return rows;
}
