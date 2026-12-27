"""Compatibility entry point for Docker Compose."""
from pipeline.flow import run_batch as publish

if __name__ == "__main__":
    publish()
