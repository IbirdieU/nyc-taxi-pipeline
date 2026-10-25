"""Reusable logic for the NYC Taxi incremental pipeline.

Notebooks in pipeline/ stay thin: they read parameters, call these functions,
and handle audit / errors. Functions take `spark` as an argument so they can be
unit-tested with a local SparkSession.
"""