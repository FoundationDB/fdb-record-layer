==================
HAVERSINE_DISTANCE
==================

.. _haversine_distance:

Returns the great-circle distance in meters between two points, given as latitude and longitude in degrees.

Syntax
======

.. raw:: html
    :file: haversine_distance.diagram.svg

Parameters
==========

``HAVERSINE_DISTANCE(lat1, lon1, lat2, lon2)``
    ``lat1`` and ``lon1`` are the latitude and longitude of the first point. ``lat2`` and ``lon2`` are the latitude and
    longitude of the second point. All four arguments are in **degrees**, with **latitude first**. Other systems order
    the coordinates differently (some take longitude first), so check the order when you port a query.

Returns
=======

The distance in **meters** as a ``DOUBLE``. The distance is measured on a sphere (the haversine formula with a mean
Earth radius), not on an ellipsoid, so it can differ from ellipsoidal distances by a fraction of a percent. Numeric
arguments of any type are promoted to ``DOUBLE``.

Using a spatial index
=====================

A comparison of the form ``HAVERSINE_DISTANCE(latColumn, lonColumn, lat, lon) <= radius`` can be served by a
:ref:`spatial index <spatial_index_syntax>` on ``(latColumn, lonColumn)``. Only ``<=`` is pushed down into the index.
Other comparisons, such as ``<``, are evaluated as a filter on each row. If the index is partitioned, the query must
also bind every partition column with ``=``.

Examples
========

Setup
-----

.. code-block:: sql

    CREATE TABLE places(
        zone STRING,
        id STRING,
        name STRING,
        lat DOUBLE,
        lon DOUBLE,
        PRIMARY KEY(zone, id))

    CREATE SPATIAL INDEX places_geo_idx USING RTREE ON places(lat, lon) PARTITION BY(zone)

    INSERT INTO places VALUES
        ('west', 'sf', 'San Francisco', 37.7749, -122.4194),
        ('west', 'pa', 'Palo Alto', 37.4419, -122.1430),
        ('west', 'la', 'Los Angeles', 34.0522, -118.2437),
        ('east', 'ny', 'New York', 40.7128, -74.0060)

Places within 100 km of a point
-------------------------------

.. code-block:: sql

    SELECT name FROM places
    WHERE zone = 'west' AND HAVERSINE_DISTANCE(lat, lon, 37.5, -122.0) <= 100000.0

.. list-table::
    :header-rows: 1

    * - :sql:`name`
    * - :json:`"San Francisco"`
    * - :json:`"Palo Alto"`

The radius is in meters, so ``100000.0`` is 100 km.
