from __future__ import annotations

from typing import Any

import pandas as pd

from qdata.catalog import Catalog
from qdata.storage import CanonicalStore


class Materializer:
    """Writes one canonical partition version and registers it in the catalog.

    Registration happens only after the version directory is fully published, so
    the catalog can never point at a partition that has no payload.
    """

    def __init__(self, root, catalog: Catalog | None = None):
        self.catalog = catalog or Catalog(root)
        self.store = CanonicalStore(root)

    def materialize(
        self,
        dataset: str,
        partition_value: str,
        data: pd.DataFrame,
        *,
        contract_version: str = "1.0.0",
        raw_hashes: tuple[str, ...] = (),
        binding_version: str = "1.0.0",
        transform_version: str = "1.0.0",
        merge_policy_version: str = "1.0.0",
        provenance: dict[str, Any] | None = None,
        field_state: pd.DataFrame | None = None,
    ) -> dict[str, str]:
        result = self.store.write_version(
            dataset, partition_value, data,
            contract_version=contract_version, raw_hashes=raw_hashes,
            binding_version=binding_version, transform_version=transform_version,
            merge_policy_version=merge_policy_version, provenance=provenance,
            field_state=field_state,
        )
        self.store.verify(result["path"])
        self.catalog.register_partition(
            version_id=result["version_id"], dataset=dataset, partition_value=partition_value,
            path=result["path"], checksum=result["checksum"],
            materialization_id=result["materialization_id"], contract_version=contract_version,
            metadata=provenance,
        )
        return result


__all__ = ["Materializer"]
