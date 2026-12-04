How the result database works
==============================

.. include:: experimental.inc

Register shapes or SPARQL queries to create empty tables. Call
``refresh()`` to fill them. The figures below use shortened IRIs from
the :doc:`VAV example <index>`.

Shapes define the columns
-------------------------

Each selected node shape gets a table, with one column for each property
the shape map binds. That is every ``sh:property``, even when two property
shapes share a path, plus the property inside a single-property ``sh:node``
or ``sh:and``. Columns follow the shape map's binding order: ``sh:order``
first, then a stable order for the rest.

.. code-block:: text

   SHACL                                          SQLite
   ex:VavShape                                 →  [ex:VavShape]
       focus node                              →     focus
       brick:hasPoint "supply air temperature" →     supply_air_temperature
       brick:hasPoint "airflow"                →     airflow

Shape maps fill the rows
------------------------

The shape map supplies the values Shifty found for each VAV, including
passing properties on a failing VAV. See :doc:`../../reference/shape-maps`.

.. code-block:: text

   vav1 ── temperature ── sat1
        └─ airflow ────── (empty)

   vav2 ── temperature ── sat2
        └─ airflow ────── flow2, flow3

.. list-table:: Rows in ``[ex:VavShape]``
   :header-rows: 1

   * - focus
     - supply_air_temperature
     - airflow
   * - ``vav1``
     - ``sat1``
     - ``NULL``
   * - ``vav2``
     - ``sat2``
     - ``NULL``

Shifty stores each distinct matched value in ``_shifty_result_values`` with
its ``result_id`` and ``field_name``. Both ``flow2`` and ``flow3`` appear there
under ``airflow``. The ``airflow`` cell in the shape table is ``NULL`` for
both VAVs. The binding status distinguishes zero matches from two matches.
Two airflow sensors and three dampers for one VAV yield five value rows for
those fields. Join the values table once per field to query their combinations.

SPARQL adds another table
-------------------------

The :doc:`advanced` example query combines room assignments from the data
graph with profile labels from the shapes graph.

.. code-block:: text

   Data graph   ── rooms ──┐
                           ├─→ SELECT ?focus ?profile_label ?room
   Shapes graph ── labels ─┘                 │
                                             ▼
                   vav_locations (focus, profile_label, room)

Each selected variable becomes a column. Each solution becomes a row,
with ``NULL`` for unbound variables. Queries read the input graphs before
SHACL inference. See :doc:`advanced` for graph options.

Both kinds of table store RDF terms as N-Triples text, so an IRI or blank
node can join across tables. Shifty gives distinct blank nodes distinct
labels within a refresh. Use IRIs to track a node across refreshes.

Tables share a result ID
------------------------

Each focus has one shape row and one validation row. Shifty gives both the
same ``result_id``, a 64-bit hash of the shape IRI and focus node written as 16
hex characters. Binding status is recorded once per ``result_id`` and field.
Shape rows and binding status reference the validation row. Each value row
references its field's binding status.

.. literalinclude:: ../../examples/result-database/validation.sql
   :language: sql

.. program-output:: python ../../_ext/result_database_table.py validation.sql
   :cwd: ../../examples/result-database

For an IRI focus, the ID stays consistent across refreshes and table names
because it depends only on the shape and focus. Each shape feeds one table.

``minimum_severity`` controls the conformance flag. Shifty replaces the
result rows in one transaction. A refresh error preserves the previous
snapshot.

Source code
-----------

- :download:`Python row projection and SQLite writes <../../../python/shifty/experimental/result_database.py>`
- :download:`Rust table layouts, blank nodes, and SPARQL evaluation <../../../python/src/repair/result_database.rs>`
