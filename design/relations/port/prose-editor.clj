; prose-editor: a markdown document, edited live in <prose-editor> and
; persisted. Ported from tonk's
; rust/tonk-core/assets/library/prose-editor.yaml (202 lines). Form by
; form, in the source's order. Conventions: FINDINGS.md.
;
; PROPOSED: descriptions are comments, as in issue.clj.
;
; <prose-editor> is defined below as branch data, so the component carries
; its own editor: installing it into a space needs nothing from the host.
;
; The editor fires a debounced `change` event on every idle edit; a command
; reads the new content off the event and a rule writes it back onto the
; document entity. Reading the versioned `content` envelope (markdown + HLC)
; rather than the bare value lets the element recognize its own round-tripped
; edit by version and drop it, so the store echo never disturbs the caret.

; Attributes.

; The document's content as the <prose-editor> `content` envelope: a
; versioned wrapper (Tonk-Prose-Version header + HLC ETag) around the
; markdown body. Stored verbatim and fed back into the editor's `content`
; attribute, so the element drops its own echo by the version.
;
; The source declares this attribute twice, here and again inline in the
; `prose` concept (with a second description). Once here. YAML 20-27.
(claim (entity :prose/content text)
  {:the :io.gozala.prose/content :cardinality :one})

; Concept.

; A prose document edited with <prose-editor>.
;
; A one-field concept pinned to `tonk:prose`. The field is the claim above;
; what the concept added is a NAME for the model, which the view, the
; directory and the seed hang off. That name is `:prose`, and it has two
; definitions below: this one, whose value is a record, and the view,
; whose value has `:html/render`. A reader takes the one its value fits.
;
; PROPOSED: the pin. `tonk:prose` is a URI other code can name; a relation
; name `:prose` is a name in this notation. Whether `:prose` is, or
; publishes, an entity something outside the notation can name is not
; said. YAML 33-40.
(query (?doc :prose {:content ?content})
  (?doc :prose/content ?content))

; Command — one per idle edit.
; The <prose-editor> `change` event carries the versioned envelope on
; `event.detail.content`; `subject` carries the document's identity so the
; rule knows which document to write.

; How `<prose-editor>`'s change event fills the command. The element's own
; payload key is `content`; the subject needs no `data-*` attribute because
; `{this}` is the entity the view is rendering.
;
; The `event!: &on/prose-change` declaration (type "change", subject from
; `{this}`, content from `.detail.content`) has no form of its own: it is
; inline in the view below, as `:onchange` with the command to assert.
; See FINDINGS.md "events inline". YAML 49-56.

; Edit a prose document.
;   subject: The document being edited.
;   content: The new content envelope.
;
; The source's command is two attributes, `xyz.tonk.prose.edit/subject`
; and `xyz.tonk.prose.edit/content`; the sketch's command is ONE attribute
; whose value is the record. So `:the` names one attribute here, and what
; is written changes. See FINDINGS.md "commands are one record-valued
; attribute". YAML 58-68.
(claim ([:action] :prose/edit {:subject entity :content text})
  {:the :xyz.tonk.prose/edit :in :control :cardinality :many})

; Rule — persist the edit onto the document named by the command's subject.
; Binding `subject` to the document writes the (cardinality-one) content in
; place on that document entity, so each edit overwrites rather than
; accumulating.
;
; Persist a prose edit onto its document.
;
; PROPOSED: the rule's description. The source stores it on the rule; a
; rule here has no name and no place for one. YAML 76-83.
(assert (?doc :prose/content ?content)
  (:action :prose/edit {:subject ?doc :content ?content}))

; Element — the editor, as branch data rather than a host bundle.
;
; <tonk-prose> ported to an `element!`: the methods in `prose-editor/` are its
; custom-element class (text channel, versioned envelope, debounced
; `change`, deferred teardown, switcher events), and `core` is its
; ProseMirror editor core, built by `rust/tonk-prose/scripts/build.mjs`
; into an expression that returns `createEditor`. [...]
;
; Not `tonk-prose`: the host owns that name (and the runtime leaves
; `tonk-` tags to the host), so a page can have both. The interface is
; the same, and so is the stored envelope.
;
; The `element` relations (`:element/description`, and the keyed
; dictionaries `:element/method`, `:element/getter`, `:element/setter`)
; are claimed in core.clj.
;
; PROPOSED: three things the sketch has no spelling for, all needed here.
; 1. `&prose-editor` publishes the name `id:prose-editor` over the entity
;    the body derives; the browser finds the tag through that name. Written
;    as a fact about the name, `(id:prose-editor :name/entity ?element)`.
; 2. `?element` is bound by nothing: in an assert with no premises an
;    unbound subject is the entity derived from what is asserted about it,
;    as the source derives an entity from its body.
; 3. `!include/text ./x.js` is `(include/text "./x.js")`.
; And: a keyed dictionary is written as a record whose keys are the keys,
; each entry its own fact (`xyz.tonk.element.method/connected`), as the
; source writes it. YAML 102-149.
(assert
  [(?element :element/description
     "A ProseMirror markdown editor whose text content is the document; `change` carries the edit as a versioned envelope."
     :element/method
     {:connected (include/text "./prose-editor/connected.js")
      :disconnected (include/text "./prose-editor/disconnected.js")
      :attribute-changed (include/text "./prose-editor/attribute-changed.js")
      :mount (include/text "./prose-editor/mount.js")
      :adopt (include/text "./prose-editor/adopt.js")
      :schedule (include/text "./prose-editor/schedule.js")
      :flush (include/text "./prose-editor/flush.js")
      :emit (include/text "./prose-editor/emit.js")
      :decode (include/text "./prose-editor/decode.js")
      :encode (include/text "./prose-editor/encode.js")
      :tick (include/text "./prose-editor/tick.js")
      :observe (include/text "./prose-editor/observe.js")
      :stylesheet (include/text "./prose-editor/stylesheet.js")
      :core (include/text "./prose-editor/core.js")}
     :element/getter
     {; The document as bare markdown.
      :value "(self) => {
        const state = self.__prose;
        if (state?.editor) return state.editor.getMarkdown();
        if (state?.buffered != null) return state.buffered;
        const light = self.textContent ?? '';
        const raw = light !== '' ? light : (self.getAttribute('content') ?? self.getAttribute('value'));
        return raw === null ? '' : self.decode(raw).value;
      }"
      ; The document as the versioned envelope, for a lossless round trip.
      :content "(self) => self.encode(self.__prose?.known ?? 0n, self.value)"
      ; The last version issued or adopted, as a decimal string.
      :version "(self) => String(self.__prose?.known ?? 0n)"
      ; The live ProseMirror handle, once mounted.
      :editor "(self) => self.__prose?.editor ?? null"
      ; Documents the heading switcher offers, set by the host.
      :candidates "(self) => self.__candidates ?? []"}
     :element/setter
     {; Before the editor mounts, a write goes to the text it mounts from.
      :value "(self, next) => { if (self.__prose) self.adopt(String(next ?? '')); else self.textContent = String(next ?? ''); }"
      :content "(self, next) => { if (self.__prose) self.adopt(String(next ?? '')); else self.textContent = String(next ?? ''); }"
      :candidates "(self, next) => { self.__candidates = next; }"})
   (id:prose-editor :name/entity ?element)])

; View — render the document as an editor. The content is bound as the
; element's TEXT (between the tags), the way a <textarea> carries its value:
; the store's `content` envelope is written via set_text_content, which is
; newline- and markup-safe. `:onchange` fires the command on each idle edit;
; identity is the query's own `?doc`, so the editor needs no `data-subject`.
;
; PROPOSED: inline events. `:on<type>` names the platform event; its value
; is the fact to assert; `.detail.content` is a path read off the event at
; the time it fires (the source's `where:` source). See FINDINGS.md
; "events inline". PROPOSED: a valueless HTML attribute (`auto-focus`) is
; `true`. YAML 161-170.
(query (?doc :prose ?view)
  (?doc :prose/content ?content)
  (?view :html/render
    [:prose-editor {:onchange (:action :prose/edit {:subject ?doc
                                                    :content .detail.content})
                    :placeholder "Write something…"
                    :auto-focus true
                    :style "display: block; min-height: 12rem;"}
      ?content]))

; A directory view so `tonk render prose` (list of documents) resolves. One
; <tonk-display> per instance — the single-display directory pattern.
;
; A second view of the same model for the same renderer (facet `directory`
; beside `ui`). It cannot be another definition of `:prose` (its value
; would also have `:html/render`, so both would be computed), so it is a
; relation of its own, `:prose/directory`.
;
; PROPOSED: a relation of no entity. The directory is about every document,
; not one; its subject is the constant `:prose`, as a command's is the
; constant `:action`.
;
; DOES NOT FIT: `model={dom.host/model}`, the model the HOST display was
; rendering, read at render time. The notation reads a relation by its
; name, which is written in the form; a relation named by a variable is a
; higher-order read it does not have. Here the host's model is known to be
; `:prose`, so it is written out. Source:
;   <tonk-display entity={this} model={dom.host/model}></tonk-display>
; YAML 177-183.
(query (:prose :prose/directory ?view)
  (?doc :prose {:html/render ?item})
  (?view :html/render
    [:div {:class "prose-directory"} ... ?item]))

; Seed one document so the model resolves on first render. The seed stores a
; BARE markdown body (no envelope): the editor accepts a bare value as an
; always-adopt initial document, then stamps versions on subsequent edits.
; Re-assert this id to reset the document.
;
; PROPOSED: an entity URI written as a literal subject, `id:prose/doc`.
; YAML 192-202.
(assert (id:prose/doc :prose/content "# Hello

Start editing. Try **bold**, *italic*, ~~strike~~ and `code`.

> a quote

- [ ] a todo
- [x] a done item
"))
