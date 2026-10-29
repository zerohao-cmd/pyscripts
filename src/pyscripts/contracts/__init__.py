"""Published protobuf contract support."""

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyscripts.contracts.builder import ProtoContractPublisher, PublishedContract

__all__ = ["ProtoContractPublisher", "PublishedContract"]


def __getattr__(name: str) -> Any:
    # Importing runtime codecs also initializes this package on Ray nodes.
    # Only the control plane's publishing code needs the protocol compiler.
    if name in __all__:
        from pyscripts.contracts import builder

        value = getattr(builder, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
