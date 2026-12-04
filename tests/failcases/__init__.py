"""Deliberately bad seed fixtures, each refused by a named identity guard.

Each case mutates the shipping seed rows the build would materialize; the
shipping seed itself stays valid. `tests/test_failcases.py` builds every case
and requires the build to refuse with the case's guards.
"""
