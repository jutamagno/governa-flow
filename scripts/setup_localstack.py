"""Bootstrap LocalStack S3 buckets."""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from governa.s3_client import ensure_buckets, SCHEMA_BUCKET, SAMPLES_BUCKET


def main():
    print("Creating S3 buckets on LocalStack...")
    ensure_buckets()
    print(f"  ✓ {SCHEMA_BUCKET}")
    print(f"  ✓ {SAMPLES_BUCKET}")
    print("Done.")


if __name__ == "__main__":
    main()
