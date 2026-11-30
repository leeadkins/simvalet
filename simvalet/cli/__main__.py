"""Allow `python3 -m simvalet.cli` execution."""

import sys

from . import main

if __name__ == "__main__":
    sys.exit(main())
