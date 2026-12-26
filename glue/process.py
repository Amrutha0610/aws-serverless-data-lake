"""Script that Glue starts. The code is in the parcel_lake package (--extra-py-files)."""

import sys

from parcel_lake.process_job import main

main(sys.argv[1:])
