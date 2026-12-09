==========
ARRAY_SORT
==========

.. _array-sort:

Sorts the elements of an array.

Syntax
======

.. raw:: html
    :file: array_sort.diagram.svg

Parameters
==========

``expression``
    The array to sort. Its elements must be either of a primitive type, such as ``BIGINT``, ``STRING``, ``BOOLEAN`` or ``BYTES``, or structs.

``ORDER BY field [ASC|DESC] [NULLS FIRST|NULLS LAST], ...``
    The fields to sort an array of structs by, which is required for such an array, and not allowed for an array of a primitive type. Each ``field`` is a field of the elements, such as ``score``, or a field of a struct within them, such as ``key.string_value``. It must be of a primitive type. The elements are ordered by the first field, then by the second field for elements with equal first fields, and so on. The options and their defaults are those of the :ref:`ORDER BY <order_by>` clause of a query: ``ASC`` is the default, ``ASC`` sorts ``NULL`` fields first, and ``DESC`` sorts them last.

Returns
=======

Returns an array of the same type as ``expression``, holding the same elements in sorted order. An array of a primitive type is sorted in ascending order. The sort is stable: elements that compare as equal keep their order.

If ``expression`` is ``NULL``, the result is ``NULL``. An empty array sorts to an empty array.

Examples
========

Setup
-----

For these examples, assume we have an ``item`` table, in which each row is one item on a shelf (identified by ``shelf``), ``tags`` holds the tags of that item, and ``ratings`` holds the score that each judge gave that item:

.. code-block:: sql

    CREATE TYPE AS STRUCT rating (judge STRING, score BIGINT)

    CREATE TABLE item(
        id BIGINT,
        shelf STRING,
        tags STRING ARRAY,
        ratings rating ARRAY,
        PRIMARY KEY(id))

    CREATE INDEX item_by_shelf AS SELECT shelf FROM item ORDER BY shelf

    INSERT INTO item VALUES
        (1, 's1', ['red', 'green', 'blue'], [('ruth', 13), ('ann', 12)]),
        (2, 's1', ['green'], [('ann', 11)]),
        (3, 's2', [], NULL)

ARRAY_SORT() of an array of a primitive type
--------------------------------------------

.. code-block:: sql

    SELECT id, ARRAY_SORT(tags) AS tags FROM item

.. list-table::
    :header-rows: 1

    * - :sql:`id`
      - :sql:`tags`
    * - :json:`1`
      - :json:`["blue", "green", "red"]`
    * - :json:`2`
      - :json:`["green"]`
    * - :json:`3`
      - :json:`[]`

ARRAY_SORT() of an array of structs
-----------------------------------

.. code-block:: sql

    SELECT id, ARRAY_SORT(ratings ORDER BY judge) AS ratings FROM item

.. list-table::
    :header-rows: 1

    * - :sql:`id`
      - :sql:`ratings`
    * - :json:`1`
      - :json:`[{"JUDGE": "ann", "SCORE": 12}, {"JUDGE": "ruth", "SCORE": 13}]`
    * - :json:`2`
      - :json:`[{"JUDGE": "ann", "SCORE": 11}]`
    * - :json:`3`
      - :json:`null`

Sorting the result of ARRAY_CONCAT_AGG()
----------------------------------------

The following query collects the ``ratings`` entries of all items on a shelf, and sorts them by judge, and by descending score within a judge:

.. code-block:: sql

    SELECT shelf, ARRAY_SORT(ARRAY_CONCAT_AGG(ratings) ORDER BY judge, score DESC) AS ratings
      FROM item
     GROUP BY shelf

.. list-table::
    :header-rows: 1

    * - :sql:`shelf`
      - :sql:`ratings`
    * - :json:`"s1"`
      - :json:`[{"JUDGE": "ann", "SCORE": 12}, {"JUDGE": "ann", "SCORE": 11}, {"JUDGE": "ruth", "SCORE": 13}]`
    * - :json:`"s2"`
      - :json:`null`

See :ref:`ARRAY_CONCAT_AGG <array-concat-agg>` for how the entries are collected.

Important notes
===============

* **Sort order**: Values compare as they do in an index: numbers by value, ``FALSE`` before ``TRUE``, strings by their Unicode code points (so ``'B'`` sorts before ``'a'``), and bytes as unsigned bytes.
* **Sort keys**: Only fields can be sorted by. An ``ORDER BY`` item that is any other expression, such as ``score + 1``, raises an ``UNSUPPORTED_QUERY`` error. A field that the elements do not have, or that is a struct or an array, raises an ``INVALID_ARGUMENT_FOR_FUNCTION`` error.
* **Argument types**: An argument that is not an array, an array of structs without an ``ORDER BY`` clause, and an array of a primitive type with one raise an ``INVALID_ARGUMENT_FOR_FUNCTION`` error.
* **NULL elements**: An array cannot currently hold ``NULL`` elements (`Issue #3646 <https://github.com/FoundationDB/fdb-record-layer/issues/3646>`_). The ``NULL`` fields of struct elements sort according to ``NULLS FIRST`` or ``NULLS LAST``.
