=======
BIT_AND
=======

.. _bit-and:

Returns the bitwise AND of all non-NULL values in a group: a bit is set in the result if it is set in every one of the values.

Syntax
======

.. raw:: html
    :file: bit_and.diagram.svg

Parameters
==========

``BIT_AND(expression)``
    Combines the non-NULL values of ``expression`` in the group with a bitwise AND. ``expression`` must be of type ``INTEGER`` or ``BIGINT``. NULL values are ignored.

``ALL``
    Combines every value of ``expression``, which is the default behavior when no set quantifier is present. ``DISTINCT`` is not supported.

Returns
=======

Returns the bitwise AND of the non-NULL values, with the same type as ``expression`` (``INTEGER`` or ``BIGINT``). The values are treated as signed two's-complement integers, so negative values take part like any other bit pattern.

If all values are NULL or the input set is empty, returns ``NULL``, rather than a value with all bits set. As for the other aggregates, aggregating an empty input without ``GROUP BY`` returns a single row, and with ``GROUP BY`` returns no rows.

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

BIT_AND - Bitwise AND of all rows
---------------------------------

.. code-block:: sql

    SELECT BIT_AND(status_bits) AS all_bits FROM device

.. list-table::
    :header-rows: 1

    * - :sql:`all_bits`
    * - :json:`0`

No bit is set in all of ``1`` (``ONLINE``), ``4`` (``ALERT``) and ``5`` (both), so the result is ``0``. The ``NULL`` status bits of row 4 are ignored.

BIT_AND with GROUP BY
---------------------

.. code-block:: sql

    SELECT fleet, BIT_AND(status_bits) AS all_bits
      FROM device
     GROUP BY fleet

.. list-table::
    :header-rows: 1

    * - :sql:`fleet`
      - :sql:`all_bits`
    * - :json:`"f1"`
      - :json:`0`
    * - :json:`"f2"`
      - :json:`5`
    * - :json:`"f3"`
      - :json:`null`

The two devices of fleet ``f1`` share no bit. Fleet ``f3`` has only a ``NULL`` value, so its result is ``NULL``.

Selecting bits with a mask
--------------------------

Combine the aggregate with the bitwise ``&`` operator to select the bits of interest, here ``ONLINE``:

.. code-block:: sql

    SELECT fleet, BIT_AND(status_bits) & 1 AS all_online
      FROM device
     GROUP BY fleet

.. list-table::
    :header-rows: 1

    * - :sql:`fleet`
      - :sql:`all_online`
    * - :json:`"f1"`
      - :json:`0`
    * - :json:`"f2"`
      - :json:`1`
    * - :json:`"f3"`
      - :json:`null`

Since AND works on each bit independently, ``BIT_AND(status_bits) & 1`` and ``BIT_AND(status_bits & 1)`` give the same result.

Important notes
===============

* **Index requirement**: ``GROUP BY`` queries require an appropriate index to execute. See :ref:`Indexes <index_definition>` for details on creating indexes that support ``GROUP BY`` operations.
* **BIT_AND in indexes**: ``BIT_AND`` is evaluated while the query runs and cannot be materialized in an aggregate index, since a bitwise AND cannot be undone when a row is deleted. Defining an index over it, as in ``CREATE INDEX idx AS SELECT BIT_AND(val) FROM tab GROUP BY grp``, raises an ``UNSUPPORTED_OPERATION`` error.
* **Argument types**: Arguments of any type other than ``INTEGER`` or ``BIGINT``, such as ``BOOLEAN``, ``DOUBLE`` or ``STRING``, are rejected with an ``INVALID_ARGUMENT_FOR_FUNCTION`` error.
* **Window functions**: ``BIT_AND`` cannot be used with an ``OVER`` clause.
* See also :ref:`BIT_OR <bit-or>`.
