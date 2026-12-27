(self) => {
  self.innerHTML = `
    <style>
      .space-commands { display:none; position:fixed; z-index:20; bottom:calc(var(--tonk-space-line, 40px) + 6px);
        left:50%; transform:translateX(-50%); box-sizing:border-box; width:min(560px, calc(100% - 16px));
        max-height:calc(100dvh - var(--tonk-space-line, 40px) - 16px); padding:6px;
        color:var(--tonk-text); background:var(--tonk-sheet); box-shadow:var(--tonk-shadow);
        border-radius:var(--tonk-radius-sheet); font:400 14px/1.4 var(--tonk-font-label); }
      .space-commands:is([commanding],[data-command-status]) { display:flex; flex-direction:column; }
      .space-commands:not([commanding]) > :not(.command-status-line),
      .space-commands[commanding] > .command-status-line { display:none; }
      .space-commands header { display:flex; justify-content:space-between; gap:12px; padding:8px 10px; }
      .space-commands header > * { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
      .space-commands header span, .space-commands kbd { color:var(--tonk-text-soft); font:12px var(--tonk-font-code); }
      .space-commands command-palette { display:flex; align-items:center; order:1; gap:8px;
        padding:0 10px; border-top:1px solid var(--tonk-rule-soft); }
      .space-commands input { flex:1; min-width:0; border:0; height:40px; color:inherit; background:none;
        font:400 16px var(--tonk-font-label); outline:none; box-shadow:none; }
      .space-commands > ol.command-suggestions { overflow:auto; list-style:none; margin:0; padding:0; }
      .space-commands > ol.command-suggestions li { display:flex; flex-wrap:wrap; align-items:center;
        gap:4px 6px; min-height:38px; box-sizing:border-box; margin:0; overflow-wrap:anywhere;
        padding:6px 10px; cursor:pointer; border-radius:var(--tonk-radius-control); }
      .space-commands > ol.command-suggestions li:hover,
      .space-commands > ol.command-suggestions li[aria-selected="true"] { background:var(--tonk-wash); }
      .space-commands > ol.command-suggestions .note { cursor: default; opacity: .7; }
      .space-commands > ol.command-suggestions .verb { font-weight: 600; }
      .space-commands > ol.command-suggestions .delimiter { opacity: .65; }
      .space-commands > ol.command-suggestions .noun,
      .space-commands > ol.command-suggestions .missing { display: inline-flex; align-items: baseline;
        gap: 5px; padding: 0 6px; border: 1.5px solid currentColor; border-radius: 4px; }
      .space-commands > ol.command-suggestions .missing { border-style: dashed; opacity: .7; }
      .space-commands > ol.command-suggestions .kind { font-size: 12px; opacity: .7; }
      .space-commands > ol.command-suggestions .text::before { content: '“'; opacity: .6; }
      .space-commands > ol.command-suggestions .text::after { content: '”'; opacity: .6; }
      .space-commands > .command-status-line { display: flex; flex-wrap: wrap; align-items: baseline;
        column-gap: 10px; margin: 0; min-height: 44px; box-sizing: border-box; padding: 11px 20px;
        font: 400 17px/1.3 'IBM Plex Sans Condensed', 'Arial Narrow', sans-serif; cursor: pointer;
        box-shadow: inset 0 1px 0 color-mix(in srgb, currentColor 22%, transparent); }
      .space-commands > .command-status-line .said { font-weight: 600; }
      .space-commands > .command-status-line .case { opacity: .75; }
      .space-commands > .command-status-line[data-case="failed"] .case,
      .space-commands > .command-status-line[data-case="aborted"] .case,
      .space-commands > .command-status-line[data-case="unhandled"] .case { opacity: 1; }
    </style>
    <input type="text" role="combobox" aria-autocomplete="both" aria-controls="command-suggestions"
      aria-label="command" placeholder="type a command" autocomplete="off" spellcheck="false"><kbd aria-hidden="true">esc</kbd>`;
  self.__input = self.querySelector('input');
  const heading = self.__heading = document.createElement('header');
  heading.append(document.createElement('strong'), document.createElement('span'));
  self.parentElement.prepend(heading);
  const list = document.createElement('ol');
  list.className = 'command-suggestions';
  list.id = 'command-suggestions';
  list.setAttribute('role', 'listbox');
  self.parentElement.append(list);
  self.__list = list;
  self.__typed = '';
  self.__input.addEventListener('input', (event) => {
    const input = self.__input;
    self.__typed = input.value;
    // Complete only while typing forward at the end: after a deletion
    // the completion would put back what was just removed.
    self.__complete = !(event.inputType || '').startsWith('delete')
      && input.selectionEnd === input.value.length;
    self.update();
  });
  self.__input.addEventListener('keydown', (event) => self.key(event));
  // Leaving the line leaves command mode.
  self.__input.addEventListener('blur', () => self.dismiss());
  list.addEventListener('mousedown', (event) => event.preventDefault());
  list.addEventListener('click', (event) => {
    const row = event.target.closest('li[data-index]');
    if (!row) return;
    self.__index = Number(row.dataset.index);
    self.run();
  });
}
