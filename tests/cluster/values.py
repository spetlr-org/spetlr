from functools import lru_cache

from spetlr.functions import init_dbutils


@lru_cache
def getValue(secret_name: str):
    return init_dbutils().secrets.get("values", secret_name)


def resourceName():
    return getValue("resourceName")


def volumePath(*parts: str) -> str:
    """Path in the managed volume that the integration test setup provides
    for files written by tests, such as streaming checkpoints.
    Unity Catalog does not allow these on DBFS (/tmp or /mnt)."""
    return "/".join([f"/Volumes/{resourceName()}/volumes/tests", *parts])
