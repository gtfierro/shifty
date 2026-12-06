Reference
=========

These pages document signatures, arguments, defaults, and return values by
interface. For usage examples and design explanations, see the
:doc:`how-to guides <../how-to/index>` and
:doc:`../explanation/index`.

.. list-table::
   :widths: 24 18 58
   :header-rows: 1

   * - Interface
     - Stability
     - Contents
   * - :doc:`cli`
     - Stable
     - Every command and flag of the ``shifty`` binary.
   * - :doc:`python`
     - Stable
     - The ``pyshifty`` validation, inference, and prepared-validator API.
   * - :doc:`cpp`
     - Stable
     - The C++17 static library: dataset, prepared validator, and the
       shape-map vocabulary.
   * - :doc:`evidence`
     - Stable
     - The evidence data model: sessions, runs, polarity, projections, and
       serialization.
   * - :doc:`shape-maps`
     - Stable
     - Typed keys, bindings, and terms.
   * - :doc:`feature-support`
     - Stable
     - Which parts of SHACL Core and SHACL-AF are implemented, and what
       happens at the edges.
   * - :doc:`../experimental/repair/reference`
     - Experimental
     - Sessions, templates, holes, plans, deltas, and the validation gate.
   * - :doc:`../experimental/shapeshift/reference`
     - Experimental
     - Shapeshift SHACL mappings, reserved words, and ``shifty shape`` commands.
   * - :doc:`../experimental/violation-generation/reference`
     - Experimental
     - Violation universes, injections, cases, expansion limits, and CLI.
   * - :doc:`../experimental/result-database/reference`
     - Experimental
     - SQLite shape tables, SPARQL query tables, and validation metadata.

``Stable`` means compatibility is intended across minor releases.
``Experimental`` APIs may change as their semantics and use cases settle.

The Rust API is documented separately on
`docs.rs/shifty-engine <https://docs.rs/shifty-engine>`_.

.. toctree::
   :maxdepth: 1
   :hidden:

   cli
   python
   cpp
   evidence
   shape-maps
   feature-support
