Build and embed the WebAssembly module
======================================

The whole engine compiles to WebAssembly, so validation and inference run
inside the browser tab, with no server component. :doc:`../playground` covers
the hosted build and what it can do; this page is about running that same
module yourself.

Build it locally
----------------

The playground needs the compiled WebAssembly module:

.. code-block:: bash

   # requires the wasm32 target and wasm-bindgen-cli version in Cargo.lock
   ./crates/shifty-wasm/build.sh

   python3 -m http.server -d crates/shifty-wasm
   # open http://localhost:8000/example/

Embed it in your own page
-------------------------

Serve the generated ``pkg/`` directory beside a page with a module script:

.. code-block:: html

   <script type="module">
     import init, { validate } from "./pkg/shifty_wasm.js";

     await init();
     const shapes = `@prefix sh: <http://www.w3.org/ns/shacl#> .
       @prefix ex: <http://example.org/> .
       ex:PersonShape a sh:NodeShape ; sh:targetClass ex:Person ;
         sh:property [ sh:path ex:name ; sh:minCount 1 ] .`;
     const data = `@prefix ex: <http://example.org/> .
       ex:bob a ex:Person .`;
     const result = validate(shapes, data, { graphMode: "data" });
     console.log(result.conforms, result.violations);
   </script>

``graphMode`` defaults to ``"union"``, matching Python and CLI validation. Pass
``"data"`` to evaluate only the data graph. Inference and sorting default to
``true`` whether options are omitted, ``null``, or ``{}``. ``shapeNames``
(alias ``entryShapeNames``) restricts validation to named entry-point shape
IRIs while referenced helper shapes are still evaluated normally. Unsupported
features reject the call by default; ``onUnsupported: "ignore"`` requests best
effort. The `crate README
<https://github.com/gtfierro/shifty/blob/main/crates/shifty-wasm/README.md>`_
covers the remaining options and build prerequisites. The exported functions
are:

.. list-table::
   :widths: 36 64
   :header-rows: 1

   * - Function
     - Returns
   * - ``version()``
     - Package version string.
   * - ``validate(shapesRdf, dataRdf, options)``
     - ``{ conforms, violations, resultsText, diagnostics }`` — the structured
       algebra findings. Each violation has ``focusNode``, ``shapeName``,
       ``severity``, and ``reasons``; each reason has ``value``, ``path``,
       ``message``, optional ``authorMessage`` (resolved ``sh:message`` —
       prefer ``authorMessage ?? message``), ``severity``, and ``annotations``
       (``[propertyIri, ntriplesTerm]`` pairs).
   * - ``validateW3c(shapesRdf, dataRdf, options)``
     - ``{ conforms, reportTurtle, resultsText, diagnostics }`` — a W3C
       ``sh:ValidationReport``.
   * - ``infer(shapesRdf, dataRdf, options)``
     - ``{ inferredCount, totalCount, graphNtriples, inferredNtriples,
       diagnostics }``.
   * - ``ntriplesToTurtle(ntriples)``
     - Re-serializes a graph held only as N-Triples, without re-running the
       engine.
   * - ``rdfToTurtle(text, contentType?, url?)``
     - Parses RDF with optional content-type and URL format hints and
       re-serializes it as Turtle.

``diagnostics`` contains non-fatal unsupported-feature and rule-execution
messages. Invalid shapes, including malformed or unresolved SPARQL prefixes,
reject the call.

Limits
------

An embedded module carries the same download size and memory ceiling as the
hosted build; :doc:`../playground` describes both.
