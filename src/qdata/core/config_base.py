from abc import ABC, abstractmethod
from typing import Any


class ConfigurableMixin(ABC):
    """过渡基类，消除 quality_gate/overfitting/fdr 中的 defaults.update 模板"""

    @classmethod
    @abstractmethod
    def get_default_config(cls) -> dict[str, Any]: ...

    def _init_config(self, config: dict[str, Any] | None = None) -> dict[str, Any]:
        defaults = self.get_default_config()
        if config is not None:
            defaults.update(config)
        return defaults
