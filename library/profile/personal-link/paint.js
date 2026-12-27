(self) => {
  const {data,panel} = self._state;
  const button = (key,name,main=false) => '<button type="button" class="hub-btn'+(main?' hub-btn--main':'')+'" data-personal="'+key+'">'+name+'</button>';
  let detail = 'Anyone with your link can request access. Keep Sharing open to let people in automatically.';
  let actions = button('retry','Check again');
  if (data?.state === 'empty') {
    if (panel === 'choose') {
      detail = 'Choose what people can do when they join. This permission applies to everyone using your link.';
      actions = button('cancel','Cancel') + button('read','Read only') + button('write','Read and edit');
    } else actions = button('choose','Create link',true);
  } else if (data?.state === 'ready') {
    const role = data.scope === 'Read' ? 'Read only' : 'Read and edit';
    const expiry = data.expires ? ' · Until '+new Date(data.expires*1000).toLocaleDateString() : '';
    detail = role + expiry + ' · ' + data.pending + ' waiting · ' + data.issued + (data.issued === 1 ? ' grant issued.' : ' grants issued.') + ' Keep Sharing open to let people in automatically.';
    if (data.declined) detail += ' Unable to confirm ' + data.declined + ' requests.';
    actions = button('rotate','Replace link') + button('copy','Copy link',true);
    if (data.frozen || panel === 'rotate') {
      detail = (data.frozen ? 'New requests are paused. Finish replacing your link.' : 'Replace your link? The old link will stop accepting requests.') +
        ' Eligible requests already received will be granted first. Existing members keep their access.';
      actions = (data.frozen ? '' : button('cancel','Cancel')) + button('confirm',data.frozen?'Resume replacement':'Replace link',true);
    } else if (!data.url) {
      detail = 'This link has expired.';
      actions = '';
    }
  }
  self.innerHTML = '<div class="access-row"><strong>Your invite link</strong><div>'+actions+'</div></div>'+
    '<p class="hub-note" data-personal-detail></p><p class="hub-note" role="status"></p>';
  self.querySelector('[data-personal-detail]').textContent = detail;
}
