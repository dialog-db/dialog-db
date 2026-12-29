; prose-editor: a markdown document edited live in <prose-editor>, from tonk's
; rust/tonk-core/assets/library/prose-editor.yaml at 1d7b904. Read after core.
;
; The editor reports an edit as a `change` event whose detail holds the content
; as a versioned envelope. The envelope is stored whole, so the element knows
; its own edit by the version when it comes back and drops it.

; The document's content as the envelope: a header with the version, and the
; markdown under it.
(concept :prose/content :the io.gozala.prose/content :as text)

; A prose document. YAML pins it to `tonk:prose`.
(concept :tonk/prose :the xyz.tonk/prose :as {:content text})
(rule (deduce (?this :tonk/prose {:content ?content}))
  (?this :prose/content ?content))

; Edit a prose document.
;   :subject - The document being edited.
;   :content - The new content envelope.
(concept :prose/edit :the xyz.tonk.prose/edit :as {:subject entity :content text})

; An edit is written to its document, in place of the last.
(induce {:when   #{(_ :prose/edit! {:subject ?subject :content ?content})}
         :assert #{(?subject :prose/content ?content)}})

; The editor. Its source is JavaScript in files beside this one.
; GAP: a document has no way to hold a file's text, `!include/text`. Each
; `@include` here is put in by `embed.py`.
(assert (id:prose-editor :name/referent tonk:element/prose-editor))
(assert (tonk:element/prose-editor :element/description
          "A ProseMirror markdown editor whose text content is the document; `change` carries the edit as a versioned envelope."))
(assert (tonk:element/prose-editor :element/method {"connected" "@include ./prose-editor/connected.js"}))
(assert (tonk:element/prose-editor :element/method {"disconnected" "@include ./prose-editor/disconnected.js"}))
(assert (tonk:element/prose-editor :element/method {"attribute-changed" "@include ./prose-editor/attribute-changed.js"}))
(assert (tonk:element/prose-editor :element/method {"mount" "@include ./prose-editor/mount.js"}))
(assert (tonk:element/prose-editor :element/method {"adopt" "@include ./prose-editor/adopt.js"}))
(assert (tonk:element/prose-editor :element/method {"schedule" "@include ./prose-editor/schedule.js"}))
(assert (tonk:element/prose-editor :element/method {"flush" "@include ./prose-editor/flush.js"}))
(assert (tonk:element/prose-editor :element/method {"emit" "@include ./prose-editor/emit.js"}))
(assert (tonk:element/prose-editor :element/method {"decode" "@include ./prose-editor/decode.js"}))
(assert (tonk:element/prose-editor :element/method {"encode" "@include ./prose-editor/encode.js"}))
(assert (tonk:element/prose-editor :element/method {"tick" "@include ./prose-editor/tick.js"}))
(assert (tonk:element/prose-editor :element/method {"observe" "@include ./prose-editor/observe.js"}))
(assert (tonk:element/prose-editor :element/method {"stylesheet" "@include ./prose-editor/stylesheet.js"}))
(assert (tonk:element/prose-editor :element/method {"core" "@include ./prose-editor/core.js"}))
(assert (tonk:element/prose-editor :element/getter {"value" "(self) => {
  const state = self.__prose;
  if (state?.editor) return state.editor.getMarkdown();
  if (state?.buffered != null) return state.buffered;
  const light = self.textContent ?? '';
  const raw = light !== '' ? light : (self.getAttribute('content') ?? self.getAttribute('value'));
  return raw === null ? '' : self.decode(raw).value;
}
"}))
(assert (tonk:element/prose-editor :element/getter {"content" "(self) => self.encode(self.__prose?.known ?? 0n, self.value)
"}))
(assert (tonk:element/prose-editor :element/getter {"version" "(self) => String(self.__prose?.known ?? 0n)
"}))
(assert (tonk:element/prose-editor :element/getter {"editor" "(self) => self.__prose?.editor ?? null
"}))
(assert (tonk:element/prose-editor :element/getter {"candidates" "(self) => self.__candidates ?? []
"}))
(assert (tonk:element/prose-editor :element/setter {"value" "(self, next) => { if (self.__prose) self.adopt(String(next ?? '')); else self.textContent = String(next ?? ''); }
"}))
(assert (tonk:element/prose-editor :element/setter {"content" "(self, next) => { if (self.__prose) self.adopt(String(next ?? '')); else self.textContent = String(next ?? ''); }
"}))
(assert (tonk:element/prose-editor :element/setter {"candidates" "(self, next) => { self.__candidates = next; }
"}))

; The document as an editor. The content is the element's text, as a
; <textarea>'s is.
; `auto-focus` is listed for `prose-editor` by the page (`listed.txt`).
(concept :prose-view/ui :the xyz.tonk.prose.view/ui :as {:html any})

(view/html (?this :prose-view/ui ?view)
  (?this :tonk/prose {:content ?content})
  (?view = [:prose-editor {:placeholder "Write something…"
                           :auto-focus true
                           :style "display: block; min-height: 12rem;"
                           :onchange (:prose/edit! {:subject ?this :content .detail.content})}
             ?content]))

; Every document.
(concept :prose-view/directory :the xyz.tonk.prose.view/directory :as {:html any})

(view/html (tonk:prose :prose-view/directory ?view)
  (?document :prose-view/ui {:html ?editor})
  (?view = [:div {:class "prose-directory"} ... (distinct [:div ?editor])]))

; One document to start with, its content bare markdown with no version.
(assert (id:prose/doc :prose/content "# Hello

Start editing. Try **bold**, *italic*, ~~strike~~ and `code`.

> a quote

- [ ] a todo
- [x] a done item
"))
