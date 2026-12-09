======
BIT_OR
======

.. _bit-or:

Returns the bitwise OR of all non-NULL values in a group: a bit is set in the result if it is set in any of the values.

Syntax
======

.. raw:: html
    :file: bit_or.diagram.svg

Parameters
==========

``BIT_OR(expression)``
    Combines the non-NULL values of ``expression`` in the group with a bitwise OR. ``expression`` must be of type ``INTEGER`` or ``BIGINT``. NULL values are ignored.

``ALL``
    Combines every value of ``expression``, which is the default behavior when no set quantifier is present. ``DISTINCT`` is not supported.

Returns
=======

Returns the bitwise OR of the non-NULL values, with the same type as ``expression`` (``INTEGER`` or ``BIGINT``). The values are treated as signed two's-complement integers, so negative values take part like any other bit pattern.

If all values are NULL or the input set is empty, returns ``NULL``, rather than ``0``. As for the other aggregates, aggregating an empty input without ``GROUP BY`` returns a single row, and with ``GROUP BY`` returns no rows.

Examples
========

Setup
-----

For these examples, assume we have a ``device`` table, in which each row is one device of a fleet (identified by ``fleet``) and ``status_bits`` is a set of bits: ``ONLINE = 1``, ``CHARGING = 2``, ``ALERT = 4``.

.. code-block:: sql

    CREATE TABLE device(
        id BIGINT,
        fleet STRING,
        status_bits BIGINT,
        PRIMARY KEY(id))

    CREATE INDEX device_by_fleet AS SELECT fleet FROM device ORDER BY fleet

    INSERT INTO device VALUES
        (1, 'f1', 1),
        (2, 'f1', 4),
        (3, 'f2', 5),
        (4, 'f3', NULL)

BIT_OR - Bitwise OR of all rows
-------------------------------

.. code-block:: sql

    SELECT BIT_OR(status_bits) AS any_bits FROM device

.. list-table::
    :header-rows: 1

    * - :sql:`any_bits`
    * - :json:`5`

The status bits ``1`` (``ONLINE``), ``4`` (``ALERT``) and ``5`` (both) combine to ``5``. The ``NULL`` status bits of row 4 are ignored.

BIT_OR with GROUP BY
--------------------

.. code-block:: sql

    SELECT fleet, BIT_OR(status_bits) AS any_bits
      FROM device
     GROUP BY fleet

.. list-table::
    :header-rows: 1

    * - :sql:`fleet`
      - :sql:`any_bits`
    * - :json:`"f1"`
      - :json:`5`
    * - :json:`"f2"`
      - :json:`5`
    * - :json:`"f3"`
      - :json:`null`

Fleet ``f1`` has one device that is ``ONLINE`` and another that has an ``ALERT``, so the fleet has both bits. Fleet ``f3`` has only a ``NULL`` value, so its result is ``NULL``.

Selecting bits with a mask
--------------------------

Combine the aggregate with the bitwise ``&`` operator to select the bits of interest, here ``ONLINE``:

.. code-block:: sql

    SELECT fleet, BIT_OR(status_bits) & 1 AS any_online
      FROM device
     GROUP BY fleet

.. list-table::
    :header-rows: 1

    * - :sql:`fleet`
      - :sql:`any_online`
    * - :json:`"f1"`
      - :json:`1`
    * - :json:`"f2"`
      - :json:`1`
    * - :json:`"f3"`
      - :json:`null`

Since OR works on each bit independently, ``BIT_OR(status_bits) & 1`` and ``BIT_OR(status_bits & 1)`` give the same result.

Important notes
===============

* **Index requirement**: ``GROUP BY`` queries require an appropriate index to execute. See :ref:`Indexes <index_definition>` for details on creating indexes that support ``GROUP BY`` operations.
* **BIT_OR in indexes**: ``BIT_OR`` is evaluated while the query runs and cannot be materialized in an aggregate index, since a bitwise OR cannot be undone when a row is deleted. Defining an index over it, as in ``CREATE INDEX idx AS SELECT BIT_OR(val) FROM tab GROUP BY grp``, raises an ``UNSUPPORTED_OPERATION`` error.
* **Argument types**: Arguments of any type other than ``INTEGER`` or ``BIGINT``, such as ``BOOLEAN``, ``DOUBLE`` or ``STRING``, are rejected with an ``INVALID_ARGUMENT_FOR_FUNCTION`` error.
* **Window functions**: ``BIT_OR`` cannot be used with an ``OVER`` clause.
* See also :ref:`BIT_AND <bit-and>`.
