async (self) => {
  // Ask both branches what the line could mean. An answer that lands
  // after a newer question is dropped.
  const typed = self.__typed || '';
  const asked = {};
  self.__asked = asked;
  const space = self.getAttribute('space') || null;
  const panel = self.closest('.space-commands');
  if (!window.tonk || !(panel && panel.hasAttribute('commanding'))) return;
  // The branch of the space the page shows: `main` unless the page
  // is on another one.
  const on = space && `${self.getAttribute('branch') || 'main'}@${space}`;
  const branches = [on, self.getAttribute('profile')].filter(Boolean);
  if (!branches.length) return;
  // The site of the page being looked at: the space's, nested in the
  // bar's frame, else this frame's own. Its route and its selection
  // are the context every branch's rules and parser read; the page
  // reports its selection to both branches under it.
  const page = space && document.querySelector(`tonk-site[data-site][with="${on}"]`);
  const site = (page && page.getAttribute('data-site')) || (window.tonk.context || {}).site;
  const now = Date.now();
  const max = typed ? 5 : 12;
  // Each branch interprets the line (`intent/interpret`: its parser
  // records the expression and an intent per command it could mean,
  // and rules derive values for those commands' fields), then reads
  // the expression's readings back. One expression per opening.
  if (site && !self.__expression) self.__expression = `intent:${crypto.randomUUID()}`;
  const expression = site ? self.__expression : null;
  const started = performance.now();
  const timing = {};
  // The line's interpretation, a command of its own: the handler (the
  // parser) records the expression and an intent per command the line
  // could mean, and rules derive values for those commands' fields.
  // Its own transact, before the ask: the providers of one commit's
  // commands run in no order the page can count on, so an ask sent
  // beside it could be answered before the line was recorded. The
  // handler runs after the transact returns: wait until it has
  // recorded this line.
  const interpreted = async (branch) => {
    const field = (name, as) => ({ the: `tonk.dialog.intent.interpret/${name}`, as });
    await window.tonk.transact({ claims: [{ op: 'assert', application: {
      predicate: { kind: 'transient', concept: {
        description: 'Interpret what was typed in the command palette, where it was opened.',
        with: {
          expression: field('expression', 'Entity'), input: field('input', 'Text'),
          site: field('site', 'Entity'), time: field('time', 'Float'),
        } } },
      parameters: { expression, input: typed, site, time: now },
    } }] }, { with: branch });
    const recorded = { predicate: { with: { input: {
      the: 'tonk.dialog.intent.expression/input', as: 'Text', cardinality: 'one' } } },
      terms: { this: expression, input: { '?': { name: 'input' } } } };
    for (let tries = 0; tries < 100; tries++) {
      if (self.__asked !== asked) return false;
      const found = await window.tonk.query(recorded, { with: branch });
      const rows = Array.isArray(found) ? found : (found && found.rows) || [];
      if (rows.some((row) => (row.fields || {}).input === typed)) return true;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    return false;
  };
  const subject = space ? { subject: space } : {};
  // What was run from the palette is kept on the profile; the space
  // ranks its own commands and their values by it too. Read once per
  // opening.
  const profile = self.getAttribute('profile');
  if (space && profile && !self.__memory) {
    const field = (name, as) => ({ the: name, as, cardinality: 'one' });
    const recall = async (domain, extra) => {
      const found = await window.tonk.query({
        predicate: { with: {
          command: field(`${domain}/command`, 'Entity'), time: field(`${domain}/time`, 'Float'), ...extra,
        } },
        terms: Object.fromEntries(['this', 'command', 'time', ...Object.keys(extra)]
          .map((name) => [name, { '?': { name } }])),
      }, { with: profile });
      const rows = Array.isArray(found) ? found : (found && found.rows) || [];
      return rows.map((row) => ({ this: row.this, fields: row.fields || {} }));
    };
    self.__memory = Promise.all([
      recall('tonk.dialog.intent.choice', { input: field('tonk.dialog.intent.choice/input', 'Text') }),
      recall('tonk.dialog.intent.pick', { value: field('tonk.dialog.intent.pick/value', 'Entity') }),
    ]).then(([choices, picks]) => JSON.stringify({ choices, picks }))
      .catch((error) => {
        console.warn('<command-palette> memory not read', error);
        return null;
      });
  }
  const memory = space && self.__memory ? await self.__memory : null;
  if (self.__asked !== asked) return;
  // Only to the space: the profile reads its own.
  const remembered = (branch) => (memory && branch !== profile ? { memory } : {});
  // What the line could mean is the command `intent/suggest`, asked
  // of each branch through the transact path and answered by a
  // provider on the branch's stack into its `session:` layer: an
  // `intent/answer` saying how many readings, and one
  // `intent/reading` per reading, every row naming the ask. Once the
  // branch has recorded the line's interpretation, the ask names the
  // expression; with no site to interpret against, or a branch that
  // did not record it, the line itself.
  const ofExpression = (branch) => ({ expression, ...subject, now, max, ...remembered(branch) });
  const ofLine = (branch) => ({ input: typed, ...subject, now, max, site, ...remembered(branch) });
  const askTypes = { input: 'Text', memory: 'Text', now: 'Float', max: 'UnsignedInteger',
    subject: 'Entity', site: 'Entity', expression: 'Entity' };
  const askClaim = (ask, fields) => {
    const given = Object.entries(fields).filter(([, value]) => value !== undefined && value !== null);
    return { op: 'assert', application: {
      predicate: { kind: 'transient', concept: {
        description: 'Ask what a line typed in the command palette could mean.',
        with: Object.fromEntries(given.map(([name]) =>
          [name, { the: `tonk.dialog.intent.suggest/${name}`, as: askTypes[name] }])),
      } },
      parameters: { this: ask, ...Object.fromEntries(given) },
    } };
  };
  const rowsOf = (found) => (Array.isArray(found) ? found : (found && found.rows) || []);
  // The answer arrives after the transact returns: wait for it.
  const answered = async (branch, ask) => {
    const query = { predicate: { with: {
      ask: { the: 'tonk.dialog.intent.answer/ask', as: 'Entity', cardinality: 'one' },
      readings: { the: 'tonk.dialog.intent.answer/readings', as: 'UnsignedInteger', cardinality: 'one' },
    } }, terms: { this: { '?': { name: 'this' } }, ask, readings: { '?': { name: 'readings' } } } };
    for (let tries = 0; tries < 300; tries++) {
      if (self.__asked !== asked) return null;
      const rows = rowsOf(await window.tonk.query(query, { with: branch }));
      if (rows.length) return Number((rows[0].fields || {}).readings) || 0;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    return null;
  };
  const readingsOf = (branch, ask) => {
    const field = (name, as, optional) => ({
      the: `tonk.dialog.intent.reading/${name}`, as, cardinality: 'one', ...(optional ? { optional: true } : {}) });
    const names = [['rank', 'UnsignedInteger'], ['score', 'Float'], ['command', 'Entity'], ['text', 'Text'],
      ['display', 'Text'], ['nouns', 'Text'], ['listed', 'Boolean'], ['entities', 'Text'],
      ['input', 'Text', true], ['completion', 'Text', true], ['claim', 'Text', true]];
    return window.tonk.query({
      predicate: { with: { ask: field('ask', 'Entity'),
        ...Object.fromEntries(names.map(([name, as, optional]) => [name, field(name, as, optional)])) } },
      terms: { this: { '?': { name: 'this' } }, ask,
        ...Object.fromEntries(names.map(([name]) => [name, { '?': { name } }])) },
    }, { with: branch }).then(rowsOf);
  };
  const read = (branch, row) => {
    const fields = row.fields || {};
    const json = (text, fallback) => { try { return JSON.parse(text); } catch { return fallback; } };
    return {
      branch,
      command: fields.command,
      score: fields.score || 0,
      rank: fields.rank || 0,
      input: fields.input || '',
      display: json(fields.display, []),
      nouns: json(fields.nouns, {}),
      completion: fields.completion || null,
      claim: fields.claim ? json(fields.claim, null) : null,
      listed: Boolean(fields.listed),
      entities: json(fields.entities, []),
    };
  };
  const answers = await Promise.all(branches.map(async (branch) => {
    const done = expression ? await interpreted(branch).catch((error) => {
      console.warn('<command-palette> intent/interpret failed on', branch, error);
      return false;
    }) : false;
    if (self.__asked !== asked) return [];
    const ask = `ask:${crypto.randomUUID()}`;
    const claims = [askClaim(ask, done ? ofExpression(branch) : ofLine(branch))];
    try {
      await window.tonk.transact({ claims }, { with: branch });
    } catch (error) {
      console.warn('<command-palette> intent/suggest not asked on', branch, error);
      return [];
    }
    const count = await answered(branch, ask).catch((error) => {
      console.warn('<command-palette> intent/suggest not answered on', branch, error);
      return null;
    });
    timing[branch] = Math.round(performance.now() - started);
    if (self.__asked !== asked || !count) return [];
    return readingsOf(branch, ask)
      .then((rows) => rows.map((row) => read(branch, row)).sort((a, b) => a.rank - b.rank))
      .catch((error) => {
        console.warn('<command-palette> intent/suggest not read on', branch, error);
        return [];
      });
  }));
  if (self.__asked !== asked || !panel.hasAttribute('commanding')) return;
  // How long a line took: per branch until it was answered, and in
  // all until its readings arrived. For measuring, not for behaviour.
  console.debug('[intent] answered', JSON.stringify(timing),
    'readings', Math.round(performance.now() - started), 'ms', JSON.stringify(typed));
  let readings = answers.flat();
  if (typed) {
    // One ranking across both branches, the way one branch ranks its
    // own: best first, and nothing under half the best.
    readings.sort((a, b) => b.score - a.score);
    const best = readings.length ? readings[0].score : 0;
    readings = readings.filter((reading) => reading.score >= best * 0.5);
    // A branch lists a command's values when the line means only that
    // command there. If the other branch reads it as more commands,
    // which one is meant comes first: keep each command's top value.
    if (new Set(readings.map((reading) => reading.command)).size > 1) {
      const kept = new Set();
      readings = readings.filter((reading) => {
        if (!reading.listed) return true;
        if (kept.has(reading.command)) return false;
        kept.add(reading.command);
        return true;
      });
    }
    readings = readings.slice(0, 5);
  }
  self.__proposals = readings;
  self.__note = '';
  self.__index = 0;
  self.suggest();
  self.render();
}
