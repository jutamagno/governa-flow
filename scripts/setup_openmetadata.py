"""
Bootstrap OpenMetadata hierarchy:
  DatabaseService → Database → DatabaseSchema

Run after `make up-full` confirms OpenMetadata is healthy.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from governa.openmetadata_client import OpenMetadataClient


def main():
    host = os.getenv("OPENMETADATA_HOST", "http://localhost:8585")
    token = os.getenv("OPENMETADATA_TOKEN", "")

    print(f"Connecting to OpenMetadata at {host}...")
    om = OpenMetadataClient(host=host, token=token)
    om.setup()
    print("  ✓ DatabaseService: governa-postgres")
    print("  ✓ Database:        governa")
    print("  ✓ DatabaseSchema:  public")
    print("Done.")


if __name__ == "__main__":
    main()
