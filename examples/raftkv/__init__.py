"""A replicated key-value store built on Raft, written as a normal asyncio program.

I wanted something hard to get right to point simquake at, and Raft fits well.
Apart from the filesystem interface, nothing in ``wal``, ``wire``, ``node``,
``client`` or ``serve`` knows it might be running in a simulation. The test lives
in ``scenarios`` and runs that same code inside simquake.
"""
