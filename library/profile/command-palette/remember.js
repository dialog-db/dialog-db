(self, proposal) => {
  const profile = self.getAttribute('profile');
  if (!profile) return;
  const field = (domain, name, as) => ({ the: `tonk.dialog.intent.${domain}/${name}`, as });
  const time = Date.now();
  // The command, and each entity it was given: what ranks the values
  // listed for it next time.
  const picks = (proposal.entities || []).map((value) => ({ op: 'assert', application: {
    predicate: { kind: 'durable', concept: { with: {
      command: field('pick', 'command', 'Entity'), value: field('pick', 'value', 'Entity'),
      time: field('pick', 'time', 'Float'),
    } } },
    parameters: { command: proposal.command, value, time },
  } }));
  window.tonk.transact({ claims: [{ op: 'assert', application: {
    predicate: { kind: 'durable', concept: { with: {
      command: field('choice', 'command', 'Entity'), input: field('choice', 'input', 'Text'),
      time: field('choice', 'time', 'Float'),
    } } },
    parameters: { command: proposal.command, input: proposal.input || '', time },
  } }, ...picks] }, { with: profile }).catch((error) => console.warn('<command-palette> not remembered', error));
}
