; core-elements: the elements of tonk's core.yaml at 1d7b904, read after core.clj.
;
; An element is its description and four dictionaries of text: attributes with
; their defaults, getters, setters and methods. The text of each is in a file of
; its own under core/, as tonk has it, and stands here as its include, which the
; app puts in (compare/embed.py does so for the checks).

; YAML 159.
(assert (id:blank-space :name/referent tonk:element/blank-space))
(assert (tonk:element/blank-space :element/description "Offers an example for an agent that already has write access."))
(assert (tonk:element/blank-space :element/method {"connected" "@include ./core/blank-space/connected.js"}))

; YAML 2423.
(assert (id:tab-title :name/referent tonk:element/tab-title))
(assert (tonk:element/tab-title :element/description "Names the browser tab from its `text` attribute, through the host page."))
(assert (tonk:element/tab-title :element/method {"push" "@include ./core/tab-title/push.js"}))
(assert (tonk:element/tab-title :element/method {"connected" "@include ./core/tab-title/connected.js"}))
(assert (tonk:element/tab-title :element/method {"attribute-changed" "@include ./core/tab-title/attribute-changed.js"}))

; YAML 2450.
(assert (id:page-mount :name/referent tonk:element/page-mount))
(assert (tonk:element/page-mount :element/description "Dispatches the parsed current location as a bubbling `mount` event."))
(assert (tonk:element/page-mount :element/method {"location" "@include ./core/page-mount/location.js"}))
(assert (tonk:element/page-mount :element/method {"mount" "@include ./core/page-mount/mount.js"}))
(assert (tonk:element/page-mount :element/method {"ready" "@include ./core/page-mount/ready.js"}))
(assert (tonk:element/page-mount :element/method {"connected" "@include ./core/page-mount/connected.js"}))
(assert (tonk:element/page-mount :element/method {"disconnected" "@include ./core/page-mount/disconnected.js"}))

; YAML 2508.
(assert (id:inline-editable :name/referent tonk:element/inline-editable))
(assert (tonk:element/inline-editable :element/description "A contenteditable line of text with input-like `value` and `change`."))
(assert (tonk:element/inline-editable :element/getter {"value" "@include ./core/inline-editable/value.getter.js"}))
(assert (tonk:element/inline-editable :element/setter {"value" "@include ./core/inline-editable/value.setter.js"}))
(assert (tonk:element/inline-editable :element/method {"connected" "@include ./core/inline-editable/connected.js"}))

; YAML 2566.
(assert (id:drag-frame :name/referent tonk:element/drag-frame))
(assert (tonk:element/drag-frame :element/description "Drags its contents around the viewport and docks them to an edge."))
(assert (tonk:element/drag-frame :element/attribute {"inset" "16"}))
(assert (tonk:element/drag-frame :element/attribute {"dead-zone" "4"}))
(assert (tonk:element/drag-frame :element/attribute {"dock" "edges"}))
(assert (tonk:element/drag-frame :element/attribute {"handle" ""}))
(assert (tonk:element/drag-frame :element/method {"options" "@include ./core/drag-frame/options.js"}))
(assert (tonk:element/drag-frame :element/method {"handle-of" "@include ./core/drag-frame/handle-of.js"}))
(assert (tonk:element/drag-frame :element/method {"place" "@include ./core/drag-frame/place.js"}))
(assert (tonk:element/drag-frame :element/method {"snap" "@include ./core/drag-frame/snap.js"}))
(assert (tonk:element/drag-frame :element/method {"settle" "@include ./core/drag-frame/settle.js"}))
(assert (tonk:element/drag-frame :element/method {"connected" "@include ./core/drag-frame/connected.js"}))
(assert (tonk:element/drag-frame :element/method {"disconnected" "@include ./core/drag-frame/disconnected.js"}))
