(self, url) => {
  const [address, key = ''] = url.replace(/^https?:\/\//, '').split('#');
  const host = address.split('/')[0];
  return `${host}/…#${key.slice(0, 3)}•••`;
}
