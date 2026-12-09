================
ARRAY_CONCAT_AGG
================

.. _array-concat-agg:

Concatenates the arrays of a group into a single array.

Syntax
======

.. raw:: html
    :file: array_concat_agg.diagram.svg

Parameters
==========

``expression``
    The array contributed by each row of the group. Must be of an ``ARRAY`` type, whose elements may be of any type, including structs. ``NULL`` arrays are ignored.

``ALL``
    Concatenates every array of ``expression``, which is the default behavior when no set quantifier is present.

Returns
=======

Returns an array with the same element type as ``expression``. It holds the elements of the group's non-``NULL`` arrays, one array after the other, in the order in which the rows are read. Duplicate elements are kept.

* If the group has at least one non-``NULL`` array, the result is an array. If all of these arrays are empty, the result is the empty array ``[]``.
* If the group has no non-``NULL`` array (that is, all its arrays are ``NULL``, or the input is empty), the result is ``NULL``.

As for the other aggregates, aggregating an empty input without ``GROUP BY`` returns a single row, and with ``GROUP BY`` returns no rows.

Examples
========

Setup
-----

For these examples, assume we have a ``doc_version`` table, in which each row is one version of a document (identified by ``doc``) and ``tags`` holds the tags of that version:

.. code-block:: sql

    CREATE TABLE doc_version(
        id BIGINT,
        doc STRING,
        tags STRING ARRAY,
        PRIMARY KEY(id))

    CREATE INDEX doc_version_by_doc AS SELECT doc FROM doc_version ORDER BY doc

    INSERT INTO doc_version VALUES
        (1, 'd1', ['urgent', 'legal']),
        (2, 'd1', ['legal']),
        (3, 'd2', NULL),
        (4, 'd2', []),
        (5, 'd3', NULL)

ARRAY_CONCAT_AGG() without GROUP BY
-----------------------------------

.. code-block:: sql

    SELECT ARRAY_CONCAT_AGG(tags) AS tags FROM doc_version

.. list-table::
    :header-rows: 1

    * - :sql:`tags`
    * - :json:`["urgent", "legal", "legal"]`

The ``NULL`` arrays of rows 3 and 5 are ignored, and the empty array of row 4 contributes no elements. The tag ``legal`` appears twice, since duplicates are kept.

ARRAY_CONCAT_AGG() with GROUP BY
--------------------------------

.. code-block:: sql

    SELECT doc, ARRAY_CONCAT_AGG(tags) AS tags
      FROM doc_version
     GROUP BY doc

.. list-table::
    :header-rows: 1

    * - :sql:`doc`
      - :sql:`tags`
    * - :json:`"d1"`
      - :json:`["urgent", "legal", "legal"]`
    * - :json:`"d2"`
      - :json:`[]`
    * - :json:`"d3"`
      - :json:`null`

Document ``d2`` has a ``NULL`` array and an empty one, so its result is the empty array. Document ``d3`` has only a ``NULL`` array, so its result is ``NULL``.

Unnesting the result
--------------------

The result can be unnested in a correlated ``FROM`` clause like any other array. The following query counts the tags of each document:

.. code-block:: sql

    SELECT g.doc, c.n
      FROM (SELECT doc, ARRAY_CONCAT_AGG(tags) AS tags FROM doc_version GROUP BY doc) AS g,
           (SELECT COUNT(*) AS n FROM g.tags AS t) AS c

.. list-table::
    :header-rows: 1

    * - :sql:`doc`
      - :sql:`n`
    * - :json:`"d1"`
      - :json:`3`
    * - :json:`"d2"`
      - :json:`0`
    * - :json:`"d3"`
      - :json:`0`

See :ref:`Unnesting <unnesting>` for the unnesting syntax. Grouping the unnested elements, as in ``(SELECT t, COUNT(*) FROM g.tags AS t GROUP BY t)``, is not supported yet and fails with an ``UNABLE_TO_PLAN`` error.

Important notes
===============

* **Required indexes**: In general, ``GROUP BY`` queries require an appropriate index to be executed. See :ref:`Indexes <index_definition>` for details on creating indexes that support ``GROUP BY`` operations.
* **ARRAY_CONCAT_AGG() in indexes**: ``ARRAY_CONCAT_AGG()`` is evaluated while the query runs and cannot be materialized in an index. Defining an index over it, as in ``CREATE INDEX idx AS SELECT ARRAY_CONCAT_AGG(arr) FROM tab GROUP BY grp``, raises an ``UNSUPPORTED_OPERATION`` error.
* **Argument types**: An argument that is not an array, such as a ``BIGINT``, a ``STRING`` or a struct, is rejected with an ``INVALID_ARGUMENT_FOR_FUNCTION`` error.
* **Element order**: The elements of each array keep their order, and the arrays follow the order in which the rows are read. That order depends on the plan used to execute the query, in particular on which index is used, if any.
* **Group size**: Like ``ARRAY_AGG()``, ``ARRAY_CONCAT_AGG()`` assembles the result in memory, and a query paused part-way through a group returns the elements collected so far in its continuation. Neither size is limited.
* **NULL elements**: An array cannot currently hold ``NULL`` elements (`Issue #3646 <https://github.com/FoundationDB/fdb-record-layer/issues/3646>`_), so the input arrays never contain any. A ``NULL`` array, on the other hand, is simply ignored.
* **Unsupported clauses**: ``DISTINCT``, an in-call ``ORDER BY`` or ``LIMIT`` clause, and an ``OVER`` clause are accepted by the parser but raise an ``UNSUPPORTED_QUERY`` error. A null-treatment clause (``IGNORE NULLS`` or ``RESPECT NULLS``) is a syntax error.
* See also :ref:`ARRAY_AGG <array-agg>`.
