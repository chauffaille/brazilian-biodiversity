"""spark-submit entry point: Bronze -> staging -> Silver. Code lives in src/ (shipped with --py-files)."""
import sys

from processing.bronze_to_silver import main

if __name__ == "__main__":
    sys.exit(main())
