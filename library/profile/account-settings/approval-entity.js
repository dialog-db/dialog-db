(self, request) => `urn:tonk:approval:${self.base58(JSON.stringify([request.audience, request.callback]))}`
