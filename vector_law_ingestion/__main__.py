"""python -m vector_law_ingestion [--scheduled | --check | --status | --dry-run | --years Y | --limit-packages N]"""

import sys

from .runner import main

if __name__ == "__main__":
    sys.exit(main())