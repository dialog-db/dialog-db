(self) => {
  const submit = self.querySelector('[data-delete-account-submit]');
  if (!submit) return;
  const armed = !!submit.dataset.email;
  if (armed === submit.hasAttribute('disabled')) {
    if (armed) submit.removeAttribute('disabled'); else submit.setAttribute('disabled', '');
  }
}
