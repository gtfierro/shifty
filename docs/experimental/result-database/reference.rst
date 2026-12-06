Result database reference
=========================

.. include:: experimental.inc

Everything here is in ``shifty.experimental.result_database``. For a
walkthrough, see :doc:`index`; for SPARQL tables, shape selection, and custom
names, see :doc:`advanced`.

``ResultDatabase``
------------------

.. code-block:: python

   from shifty.experimental.result_database import ResultDatabase

   db = ResultDatabase(database=":memory:")

Manages SQLite tables projected from SHACL shape maps and SPARQL ``SELECT``
queries. Supports the context-manager protocol (``with ResultDatabase(...) as
db:``), which closes the connection on exit.

.. list-table::
   :widths: 32 68
   :header-rows: 1

   * - Member
     - Meaning
   * - ``ResultDatabase(database=":memory:")``
     - Open or create a SQLite database. Accepts ``":memory:"``, a file path
       (``str`` or ``pathlib.Path``), or a ``sqlite:///`` URL. Enables
       ``PRAGMA foreign_keys = ON`` and initializes metadata tables. Raises
       ``ValueError`` if the database holds an incompatible Shifty schema
       version.
   * - ``connection``
     - The underlying :class:`sqlite3.Connection`.
   * - ``close()``
     - Close the SQLite connection.

``add_shape_tables``
~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

   db.add_shape_tables(
       shapes_graph,
       *,
       shape_names=None,
       shape_query=None,
       name_path=("sh:name", "rdfs:label"),
       base=None,
   ) -> None

Registers a shapes graph and creates an empty table for each selected named
node shape.

.. list-table::
   :widths: 24 76
   :header-rows: 1

   * - Argument
     - Meaning
   * - ``shapes_graph``
     - Any ``GraphInput`` (or sequence of them) accepted by ``shifty.validate``.
   * - ``shape_names``
     - Optional sequence of shape IRIs to include. When both ``shape_names``
       and ``shape_query`` are ``None``, every named node shape gets a table.
       Passing ``[]`` registers the graph for SPARQL queries without creating
       shape tables.
   * - ``shape_query``
     - Optional SPARQL ``SELECT`` query over the shapes graph binding
       ``?shape``. Additive with ``shape_names``.
   * - ``name_path``
     - One SPARQL property path or an ordered sequence of paths evaluated from
       each property shape over the shapes graph to name columns. Defaults to
       ``shifty.shapemap.DEFAULT_NAME_PATHS`` (``("sh:name", "rdfs:label")``).
       Pass ``None`` or ``[]`` to skip path-based naming.
   * - ``base``
     - Base IRI for resolving relative IRIs while parsing.

Idempotent when the canonicalized shapes graph (RDFC-1.0, including base and
prefixes) and ``name_path`` match an existing registration for a shape. Raises
``ValueError`` if a shape is re-registered from a different graph or with a
different ``name_path``, or if table or column names collide.

``add_query_table``
~~~~~~~~~~~~~~~~~~~

.. code-block:: python

   db.add_query_table(name, query, *, graph_mode="union") -> None

Creates an empty table whose ``TEXT`` columns are the projected variables of a
SPARQL ``SELECT`` query (``SELECT *`` projects in-scope variables in
alphabetical order).

.. list-table::
   :widths: 24 76
   :header-rows: 1

   * - Argument
     - Meaning
   * - ``name``
     - Table name. Must not start with ``_shifty_result_``.
   * - ``query``
     - SPARQL ``SELECT`` query string. Declare prefixes in the query itself.
   * - ``graph_mode``
     - ``"union"`` (default: data plus all registered shapes graphs),
       ``"data"`` (data only), or ``"shapes"`` (registered shapes graphs only).

Idempotent when ``name``, ``query``, and ``graph_mode`` all match; raises
``ValueError`` on a conflicting definition.

``refresh``
~~~~~~~~~~~

.. code-block:: python

   db.refresh(
       data_graph,
       *,
       infer=True,
       graph_mode="union",
       minimum_severity="info",
       base=None,
   ) -> None

Validates ``data_graph`` against every registered shapes graph, executes all
registered SPARQL queries, and replaces the managed tables in one transaction.
On any loading, validation, or SPARQL error, the transaction rolls back and
previous results remain intact.

``infer``, ``graph_mode``, ``minimum_severity``, and ``base`` have the same
meanings as in :doc:`../../reference/python`. Query tables read the input
graphs before SHACL inference, using each query's saved ``graph_mode``.

SQLite schema
-------------

All RDF terms are stored as ``TEXT`` in N-Triples notation.

Shape tables
~~~~~~~~~~~~

Each registered shape gets a table named by its ``sql:tableName`` annotation,
its prefixed IRI, or its full IRI, with one row per selected focus:

.. list-table::
   :widths: 24 22 54
   :header-rows: 1

   * - Column
     - Type
     - Contents
   * - ``result_id``
     - ``TEXT PRIMARY KEY``
     - 16-character hex hash of ``(shape_iri, focus)``. Foreign key to
       ``_shifty_result_validation(result_id)``.
   * - ``focus``
     - ``TEXT NOT NULL``
     - Focus node in N-Triples spelling.
   * - ``<field>``
     - ``TEXT``
     - One column per property slot in shape-map binding order. Holds the
       matched RDF term when exactly one distinct value matched; ``NULL`` for
       zero or multiple matches.

Metadata tables and views
~~~~~~~~~~~~~~~~~~~~~~~~~

.. list-table::
   :widths: 34 66
   :header-rows: 1

   * - Object
     - Columns and purpose
   * - ``_shifty_result_validation``
     - ``(result_id TEXT PRIMARY KEY, table_name TEXT, focus TEXT, conforms
       INTEGER)``. One row per ``(table_name, focus)``. ``conforms`` is ``1``
       or ``0`` under the refresh's ``minimum_severity``.
   * - ``_shifty_result_binding_status``
     - ``(result_id TEXT, table_name TEXT, focus TEXT, field_name TEXT, status
       TEXT, value_count INTEGER, missing INTEGER)``, keyed by
       ``(result_id, field_name)``. ``status`` is ``"bound"``, ``"unbound"``,
       or ``"unavailable"``; ``value_count`` and ``missing`` are ``NULL`` when
       unavailable.
   * - ``_shifty_result_values``
     - ``(result_id TEXT, field_name TEXT, value TEXT)`` (``WITHOUT ROWID``,
       primary key on all three columns). Stores every distinct matched value
       for every field, including multi-valued fields whose shape-table column
       is ``NULL``.
   * - ``_shifty_result_missing_required_values``
     - View selecting ``(result_id, table_name, focus, field_name, missing)``
       from ``_shifty_result_binding_status`` where ``missing > 0``.

Shifty also maintains internal registration tables
(``_shifty_result_schema``, ``_shifty_result_registrations``,
``_shifty_result_tables``, ``_shifty_result_queries``). Do not modify any
``_shifty_result_*`` table directly.

Annotations
-----------

Namespace: ``sql: <https://shifty.gtf.fyi/ns/sql#>``.

- ``sql:tableName`` on a node shape overrides the generated table name.
- ``sql:columnName`` on a property shape overrides the generated column name
  verbatim (without snake-case conversion).
