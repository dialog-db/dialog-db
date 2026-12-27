(self) => {
  const view = self._linkKind === 'view';
  const role = self._linkRole;
  const roles = self._shareRole === 'admin' ? ['read', 'write', 'admin'] : ['read', 'write'];
  const radio = (name, value, label, hint, checked) => `<label class="hub-opt"><input type="radio" name="${name}" value="${value}" ${checked ? 'checked' : ''}><span>${label}</span>${hint ? `<small>${hint}</small>` : ''}</label>`;
  const option = (value, label, selected) => `<option value="${self.esc(value)}" ${selected ? 'selected' : ''}>${self.esc(label)}</option>`;
  const current = self._views?.find(item => item.path === self._linkView);
  const id = 'new-link-' + self.esc(self.dataset.space);
  const dates = [0, 1, 7, 30].map(days => option(days, days ? new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric' }).format(new Date(Date.now() + days * 86400000)) : 'never', self._linkDays === days));
  return `<form class="hub-linkform" aria-label="new link">
    <div class="hub-lf-row"><span class="hub-lf-label">type</span><div class="hub-opts" role="radiogroup" aria-label="link type">
      ${self._shareRole ? radio('kind', 'pass', 'Legacy passlink', 'removal can end member access', !view) : ''}${radio('kind', 'view', 'view', 'shows one view', view)}</div></div>
    ${view ? `<div class="hub-lf-row"><label class="hub-lf-label" for="${id}-view">shows</label><select id="${id}-view" name="view">${(self._views ?? []).map(item => option(item.path, item.name, item.path === self._linkView)).join('')}</select></div>`
    : `<div class="hub-lf-row"><span class="hub-lf-label">role</span><div class="hub-opts" role="radiogroup" aria-label="role">${roles.map(r => radio('role', r, self.roleLabel(r), r === 'admin' ? 'full space access, including managing members and links' : '', role === r)).join('')}</div></div>
    <div class="hub-lf-row"><label class="hub-lf-label" for="${id}-exp">expires</label><select id="${id}-exp" name="expires">${dates.join('')}</select></div>`}
    ${self._shareRole === null ? '<p class="hub-lf-note">You have read access, so you can only make links to views.</p>' : ''}
    ${self._shareRole === 'write' && !view ? '<p class="hub-lf-note">You can share read or write access.</p>' : ''}
    ${(view && !current || self._shareRole === undefined) ? '<p class="hub-lf-note">Link options are loading or unavailable. <button type="button" class="hub-btn" data-link-retry>try again</button></p>' : ''}
    ${view && self._manualView ? self.whole(self._manualView) : ''}
    <div class="hub-lf-acts"><button type="button" class="hub-btn" data-link-cancel>not now</button>
      <button type="submit" class="hub-btn hub-btn--main" data-link-submit ${(view ? !current : !self._shareRole) ? 'disabled' : ''}>${view ? 'make link to ' + self.esc(current?.name ?? 'view') : 'make passlink with ' + self.roleLabel(role)}</button></div></form>`;
}
