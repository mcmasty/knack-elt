"""Keep dlt's working state out of the developer's home directory.

dlt stores it under ~/.dlt by pipeline name, so two test runs at once would share it and
fail at random. Set at import time: dlt reads the variable when it is first used.
"""
import os
import tempfile

_dlt_data_dir = tempfile.TemporaryDirectory(prefix="knack-elt-tests-")
os.environ["DLT_DATA_DIR"] = _dlt_data_dir.name
