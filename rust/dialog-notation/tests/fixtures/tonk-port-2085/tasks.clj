; tasks: follow the commands run in this space: what is running, what
; finished, and what failed and why. From tonk's
; rust/tonk-core/assets/library/tasks.yaml. Read after core.
;
; A command run from the command palette is stamped to be followed, and
; the space's stack keeps its invocation (`:invocation/*`, declared in
; core) in its `:session` layer: when it ran, which command it was,
; whether it was answered, failed or went unhandled, what it is doing, and
; what it produced. Never committed or replicated; it goes with the
; session. This component lists them.
;
; The page lives at `/console/tasks`. `<task-console>` subscribes to the
; space's invocations and draws one row each, newest first. Opening a row
; renders what the command produced, when it produced something.
;
; Only this space's commands: a space's pages cannot read the profile, so a
; command run on the profile (from the hub, or a profile command from the
; palette) is not listed here.

; The tasks console (`/console/tasks`): the space repository and branch,
; picked off the site entity.
(concept :tasks/console :the xyz.tonk.tasks/console :as {:repo text :branch text})
(rule (deduce (?site :tasks/console {:repo ?repo :branch ?branch}))
  (?site :site/repo ?repo :in :session)
  (?site :site/branch ?branch :in :session))

(assert (tonk:tasks/route/console
          :route/path "/console/tasks"
          :route/concept :xyz.tonk.tasks/console))

; Lists the space's invocations, newest first, with where each got to and why a failed one failed.
(assert (id:task-console :name/referent tonk:element/task-console))
(assert (tonk:element/task-console :element/description
          "Lists the space's invocations, newest first, with where each got to and why a failed one failed."))
(assert (tonk:element/task-console :element/method {"connected" "(self) => {
  if (self.__reader) return;
  const branch = self.getAttribute('with');
  if (!window.tonk || !branch) return;
  if (!self.__style) {
    self.__style = document.createElement('style');
    self.__style.textContent = `
      task-console { display: block; box-sizing: border-box; min-height: 100dvh;
        padding: 88px 16px 48px; font: 15px/1.45 system-ui, -apple-system, \"Segoe UI\", sans-serif; }
      task-console h1 { margin: 0 0 16px; font-size: 22px; }
      task-console .empty { opacity: .7; }
      task-console ol { list-style: none; margin: 0; padding: 0; max-width: 760px; }
      task-console li { border-top: 1px solid color-mix(in srgb, currentColor 18%, transparent); }
      task-console button.row { all: unset; box-sizing: border-box; width: 100%; cursor: pointer;
        display: grid; grid-template-columns: 7.5em minmax(0, 1fr) auto; gap: 12px; padding: 10px 4px; }
      task-console button.row:focus-visible { outline: 2px solid currentColor; outline-offset: -2px; }
      task-console .case { font-weight: 600; }
      task-console [data-case=\"failed\"] .case, task-console [data-case=\"aborted\"] .case,
      task-console [data-case=\"unhandled\"] .case { color: #b42318; }
      task-console .what { min-width: 0; overflow-wrap: anywhere; }
      task-console .when { opacity: .7; white-space: nowrap; }
      task-console .detail { padding: 0 4px 12px 8.5em; }
      @media (prefers-color-scheme: dark) {
        task-console [data-case=\"failed\"] .case, task-console [data-case=\"aborted\"] .case,
        task-console [data-case=\"unhandled\"] .case { color: #ff8a80; }
      }`;
    self.append(self.__style);
  }
  self.__rows = new Map();
  self.__open = self.__open || new Set();
  const one = (the, as) => ({ the, as, cardinality: 'one' });
  self.__one = one;
  const field = (name, as, optional) => ({
    the: `xyz.tonk.invocation/${name}`, as, cardinality: 'one', in: 'session:', ...(optional ? { optional: true } : {}) });
  const optional = [['answered', 'Entity'], ['failed', 'Text'], ['unhandled', 'Boolean'],
    ['state', 'Entity'], ['output', 'Entity']];
  self.__reader = window.tonk.subscribe({
    predicate: { with: {
      invoked: field('invoked', 'Float'),
      of: field('of', 'Entity'),
      ...Object.fromEntries(optional.map(([name, as]) => [name, field(name, as, true)])),
    } },
    terms: { this: { '?': { name: 'this' } }, invoked: { '?': { name: 'invoked' } },
      of: { '?': { name: 'of' } },
      ...Object.fromEntries(optional.map(([name]) => [name, { '?': { name } }])) },
  }, { with: branch }).getReader();
  const reader = self.__reader;
  (async () => {
    try {
      while (self.__reader === reader) {
        const { value, done } = await reader.read();
        if (done) return;
        self.__rows = new Map((value || []).map((row) => [row.this, row.fields || {}]));
        await self.detail();
        self.render();
      }
    } catch (error) {
      console.warn('<task-console> stopped', error);
    }
  })();
  self.render();
}
"}))
(assert (tonk:element/task-console :element/method {"disconnected" "(self) => {
  const reader = self.__reader;
  self.__reader = null;
  if (reader) reader.cancel().catch(() => {});
}
"}))
(assert (tonk:element/task-console :element/method {"detail" "async (self) => {
  // What a row says beyond the invocation's own rows: what its command
  // answers to in the palette, and the words for what it is doing. Read
  // for every row on each change, since the state can change while it runs.
  const branch = self.getAttribute('with');
  const one = self.__one;
  const read = async (field, attribute, as, of, layer) => {
    const found = await window.tonk.query({
      predicate: { with: { [field]: { ...one(attribute, as), ...(layer ? { in: layer } : {}) } } },
      terms: { this: of, [field]: { '?': { name: field } } },
    }, { with: branch }).catch(() => null);
    const rows = Array.isArray(found) ? found : (found && found.rows) || [];
    return rows.length ? (rows[0].fields || {})[field] : undefined;
  };
  await Promise.all([...self.__rows.values()].map(async (fields) => {
    // Its `action:` name, so a row says \"install\" rather than the
    // concept's content-derived id.
    const [name, status] = await Promise.all([
      fields.of ? read('name', 'tonk.dialog.intent.action/name', 'Text', fields.of) : undefined,
      fields.state ? read('status', 'xyz.tonk.state/status', 'Text', fields.state, 'session:') : undefined,
    ]);
    Object.assign(fields, { name, status });
  }));
}
"}))
(assert (tonk:element/task-console :element/method {"render" "(self) => {
  // One row per invocation, newest first: where it got to, what it is
  // doing or why it failed, and when it was run. An open row renders what
  // the command produced, when it produced something.
  if (!self.__list) {
    const title = document.createElement('h1');
    title.textContent = 'Tasks';
    self.__list = document.createElement('ol');
    self.__list.addEventListener('click', (event) => {
      const row = event.target.closest('button.row');
      if (!row) return;
      const id = row.dataset.invocation;
      if (self.__open.has(id)) self.__open.delete(id);
      else self.__open.add(id);
      self.render();
    });
    self.__empty = document.createElement('p');
    self.__empty.className = 'empty';
    self.__empty.textContent = 'Nothing has run here lately. Commands you run from the command line show up here.';
    self.append(title, self.__empty, self.__list);
  }
  const words = {
    'case:active': 'running',
    'case:done': 'done',
    'case:failed': 'failed',
    'case:aborted': 'stopped',
    'case:unhandled': 'not handled',
  };
  // Where an invocation got to: a failure whatever else came, then an
  // answer or an output (a command a rule handled has only that), then
  // dialog's unhandled, which a rule-handled command also carries.
  const caseOf = (fields) => {
    if (fields.failed) return 'case:failed';
    if (fields.answered || fields.output) return 'case:done';
    if (fields.unhandled) return 'case:unhandled';
    return 'case:active';
  };
  const rows = [...(self.__rows || new Map()).entries()]
    .sort(([, a], [, b]) => (b.invoked || 0) - (a.invoked || 0));
  self.__empty.hidden = rows.length > 0;
  const branch = self.getAttribute('with');
  self.__list.textContent = '';
  for (const [id, fields] of rows) {
    const item = document.createElement('li');
    const now = caseOf(fields);
    const name = now.replace(/^case:/, '');
    item.dataset.case = name;
    const row = document.createElement('button');
    row.className = 'row';
    row.dataset.invocation = id;
    row.setAttribute('aria-expanded', String(self.__open.has(id)));
    const part = (className, text) => {
      const span = document.createElement('span');
      span.className = className;
      span.textContent = text;
      return span;
    };
    // The command by what it answers to, then what it is doing or why it
    // failed.
    const command = fields.name || 'a command';
    const detail = now === 'case:failed' ? fields.failed : now === 'case:active' ? fields.status : '';
    const what = detail ? `${command}: ${detail}` : command;
    const at = new Date(fields.invoked || 0);
    row.append(
      part('case', words[now] || name),
      part('what', what),
      part('when', at.toLocaleTimeString()),
    );
    item.append(row);
    if (self.__open.has(id) && fields.output) {
      const detail = document.createElement('div');
      detail.className = 'detail';
      const display = document.createElement('tonk-display');
      display.setAttribute('with', branch);
      display.setAttribute('entity', fields.output);
      detail.append(display);
      item.append(detail);
    }
    self.__list.append(item);
  }
}
"}))
