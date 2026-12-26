"""The independent test suite of the ordered boundary kernel (#597, for #557).

The kernel finds where runs of equal keys start in a stream of batches. This
package tests any implementation of it through ``adapter.Kernel``;
``adapter.py`` says how to connect one, and ``docs/ORDERED_BOUNDARY_SUITE.md``
how to run the suite and what it was checked against.

Nothing here imports SeqFrame's comparators or takes an expected result from it:

- ``reference.py`` computes runs, groups and order violations from Python values;
- ``values.py`` builds the Arrow arrays that hold those values;
- ``scenarios.py`` generates, replays and minimizes inputs;
- ``doubles.py`` holds two correct kernels and the faults they can take on;
- ``checks.py`` holds the checks, each a function of a kernel and a path.
"""
