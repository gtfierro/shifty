SHACL conformance
=================

Shifty is tested against the official W3C SHACL 1.0 test suite.

Recorded results
----------------

Recorded on **2026-12-04** from the **0.7.0-alpha.2** prerelease at
`27d337a <https://github.com/gtfierro/shifty/commit/27d337adebbe3e8f8264902f380e4f54b0ccb116>`_.

.. list-table::
   :header-rows: 1
   :widths: 49 12 17 12 10

   * - Suite section
     - Passed
     - Expected failures
     - Failed
     - Errors
   * - SHACL Core (approved)
     - 98
     - 0
     - 0
     - 0
   * - SHACL-SPARQL (approved)
     - 21
     - 1
     - 0
     - 0
   * - SHACL-SPARQL (proposed)
     - 1
     - 0
     - 0
     - 0

CLI and Python file-input results matched on all 121 cases. The expected
failure, ``sparql/pre-binding/unsupported-sparql-002``, covers a difference
between SHACL 1.0 and 1.2. SHACL 1.0 rejects any ``VALUES`` clause in these
queries. Shifty follows the SHACL 1.2 rule that rejects ``VALUES`` bindings
for potentially pre-bound variables such as ``$this``. The case binds an
unrelated variable.

- :download:`EARL implementation report <../conformance-results/27d337a/shifty-earl.ttl>`
- :download:`Per-test results and run metadata (JSON) <../conformance-results/27d337a/results.json>`
- :download:`CLI/Python parity results (JSON) <../conformance-results/27d337a/parity.json>`
- :download:`Report checksums <../conformance-results/27d337a/SHA256SUMS>`

See the `conformance archive
<https://github.com/gtfierro/shifty/tree/main/conformance-results>`_ for
earlier runs and reproduction commands.

What this covers
----------------

- Each test runs with its own shapes and data, with inference off.
  Unsupported features count as errors.
- Reports are compared using the suite's own rules.
- The suite is pinned to W3C revision
  ``40231dfb97c5b606d22ae733947c0d14b4f45c07``.

It does not test SHACL-AF, SHACL-JS, or SHACL 1.2. See
:doc:`reference/feature-support` for those. These are Shifty's own results,
not a W3C endorsement.

To run the suite yourself, see :doc:`how-to/conformance`. The `conformance
workflow <https://github.com/gtfierro/shifty/actions/workflows/conformance.yml>`_
runs it on every pull request and every change to ``main``.
