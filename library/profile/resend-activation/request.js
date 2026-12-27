async (self) => {
  const button = self.querySelector('[data-resend-activation]');
  if (!button || button.disabled) return;
  button.disabled = true;
  self.say('Requesting…');
  let reader;
  let rest = false;
  try {
    await window.tonk.ready;
    if (!self.isConnected) return;
    const id = 'urn:uuid:' + Array.from(crypto.getRandomValues(new Uint32Array(4)), n => n.toString(16).padStart(8, '0')).join('');
    reader = window.tonk.subscribe({
      predicate: { with: {
        status: { the: 'xyz.tonk.resend-activation/status', as: 'Text', cardinality: 'one' },
        detail: { the: 'xyz.tonk.resend-activation/detail', as: 'Text', cardinality: 'one' },
      } },
      terms: { this: id, status: { '?': { name: 'status' } }, detail: { '?': { name: 'detail' } } },
    }).getReader();
    self.__reader = reader;
    await window.tonk.transact({ claims: [{ op: 'assert', application: {
      predicate: { kind: 'transient', concept: { with: {
        at: { the: 'xyz.tonk.resend-activation/at', as: 'natural:64' },
      } } },
      parameters: { this: id, at: Date.now() },
    } }] });
    while (self.isConnected) {
      const { value, done } = await reader.read();
      if (done) throw new Error('Resend status stream ended');
      const result = value.find(row => row.this === id)?.fields;
      if (result?.status === 'failed') {
        self.say(result.detail);
        return;
      }
      if (result?.status === 'requested') {
        self.say(result.detail + ' Check your inbox and spam folder. You can ask again in a minute.');
        rest = true;
        return;
      }
    }
  } catch (failure) {
    self.say("Couldn't confirm the request. Try again.");
  } finally {
    if (reader) await reader.cancel().catch(() => {});
    if (self.__reader === reader) self.__reader = null;
    clearTimeout(self.__rest);
    if (rest) {
      self.__rest = setTimeout(() => { button.disabled = false; }, 60000);
    } else {
      button.disabled = false;
    }
  }
}
