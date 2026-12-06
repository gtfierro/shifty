SQLite result database
======================

.. include:: experimental.inc

Shifty can store :doc:`shape map <../../reference/shape-maps>` results in
SQLite. Each node shape gets a table with one row per focus, including foci
that fail validation. Each property column holds its value when exactly one
value matched. Fields with zero or multiple matches show ``NULL``. The
shared ``_shifty_result_values`` table records every matched value.

Here is a shape, written against the `Brick <https://brickschema.org>`_
ontology, that requires every VAV to have exactly one supply-air temperature
sensor and at least one airflow sensor:

.. literalinclude:: ../../examples/result-database/shapes.ttl
   :language: turtle

And here is data for two VAVs, where ``vav1`` has no airflow sensor and
``vav2`` has two:

.. literalinclude:: ../../examples/result-database/data.ttl
   :language: turtle

Creating the database
---------------------

This script creates ``building.sqlite``, registers the shapes with
``add_shape_tables()``, which creates an empty table for each node shape, and
calls ``refresh()``, which validates the data and fills the tables:

.. literalinclude:: ../../examples/result-database/create.py
   :language: python

Pass ``":memory:"``, or nothing, to keep the database in memory instead. Open
``building.sqlite`` with any SQLite tool and look at the VAV table:

.. literalinclude:: ../../examples/result-database/vav-table.sql
   :language: sql

.. program-output:: python ../../_ext/result_database_table.py vav-table.sql
   :cwd: ../../examples/result-database

``vav1`` fails the shape because it has no airflow sensor, but its
temperature sensor still matched, so it gets a row with ``airflow`` left
``NULL``. ``vav2`` also has ``NULL`` in ``airflow`` because it has two
matches. ``COUNT(*)`` on the shape table counts the two VAVs once each.

Both properties follow ``brick:hasPoint``, so each column holds only the
points that match its qualified value shape. Column names come from each
property shape's ``rdfs:label`` in snake case, and values are RDF terms
written in N-Triples form. See :doc:`advanced` to name columns from other
predicates. The ``result_id`` column links each row to the validation result
for its focus node, as described in `Running queries`_.

Running queries
---------------

To list all the airflow sensors, join the VAVs to
``_shifty_result_values`` on ``result_id`` and filter by ``field_name``:

.. literalinclude:: ../../examples/result-database/airflow.sql
   :language: sql

.. program-output:: python ../../_ext/result_database_table.py airflow.sql
   :cwd: ../../examples/result-database

Alongside the shape tables, every refresh records how each focus did against
its shape in ``_shifty_result_validation``, one row per focus and shape. Each
shape row carries the corresponding ``result_id`` as its primary key and as
a foreign key to the validation row.

To find the VAVs that fail, join the shape table to the validation results:

.. literalinclude:: ../../examples/result-database/failing.sql
   :language: sql

.. program-output:: python ../../_ext/result_database_table.py failing.sql
   :cwd: ../../examples/result-database

To see what each failing focus is missing, query the
``_shifty_result_missing_required_values`` view:

.. literalinclude:: ../../examples/result-database/missing.sql
   :language: sql

.. program-output:: python ../../_ext/result_database_table.py missing.sql
   :cwd: ../../examples/result-database

For the full picture, ``_shifty_result_binding_status`` records every field
of every result: whether it passed, how many values matched, and how many are
missing. It has ``table_name`` and ``focus`` as well as ``result_id``, so you
can filter it directly or join it on ``result_id``:

.. literalinclude:: ../../examples/result-database/binding-status.sql
   :language: sql

.. program-output:: python ../../_ext/result_database_table.py binding-status.sql
   :cwd: ../../examples/result-database

A ``result_id`` is a 16-character hex string hashed from the shape IRI and
focus node. The same VAV keeps the same ``result_id`` across refreshes, even
if you rename the table. You can store it outside the database and look the
VAV up again later. Blank-node foci are the exception: their labels change
between refreshes, and so do their IDs.

Keeping tables up to date
-------------------------

Call ``refresh()`` again whenever the RDF changes. A database file stores its
shapes, so you can reopen it later and refresh with just the new data:

.. code-block:: python

   db = ResultDatabase("building.sqlite")
   db.refresh("data-v2.ttl")

You can also run ``create.py`` again. Registering the same shapes a second time
has no effect, so the script just refreshes the tables.

.. warning::

   Each refresh replaces every row in the tables Shifty manages, so any
   changes you make to them with SQL are lost on the next refresh. To make a
   lasting change, edit the RDF and refresh.

If a refresh fails, the database keeps the results from the previous one.
For a file created by an earlier prerelease, rerun shape and query
registration and refresh against a new SQLite file.

Next steps
----------

.. list-table::
   :widths: 30 70

   * - :doc:`advanced`
     - Add tables from SPARQL queries, choose which shapes become tables,
       rename tables and columns, and decide what counts as conforming.
   * - :doc:`how-it-works`
     - How Shifty turns shapes and data into tables and rows.
   * - :doc:`reference`
     - Python signatures, SQLite table and view schemas, and ``sql:``
       annotations.

.. toctree::
   :hidden:

   advanced
   how-it-works
   reference
