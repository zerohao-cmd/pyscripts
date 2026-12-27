"""Compatibility of immutable, previously published Hook interfaces."""

from __future__ import annotations

from packaging.requirements import InvalidRequirement, Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from sc_hook import CAPABILITIES, SDK_VERSION

from pyscripts.runtime.target import manifest_timeout

# The platform ships one SDK. These older releases use the same execution
# protocol for the listed features. Never infer support for an unknown release.
_BASE = frozenset({"hook", "remote_call", "config"})
_COMPATIBLE = {
    "0.2.0": _BASE,
    "0.2.1": _BASE | {"service_call"},
    "0.2.2": _BASE | {"service_call", "endpoint_timeout"},
}


def required_capabilities(manifest: dict) -> set[str]:
    required = {"hook", "remote_call"}
    if manifest.get("config_schema"):
        required.add("config")
        if not manifest.get("config_class"):
            required.add("multi_config")
    for endpoint in manifest.get("endpoints", ()):
        if "service" in endpoint.get("io_type", ()):
            required.add("service_call")
        if manifest_timeout(endpoint) is not None:
            required.add("endpoint_timeout")
    return required


def supports_published_sdk(manifest: dict) -> bool:
    recorded = manifest.get("required_capabilities", [])
    return (
        isinstance(recorded, list)
        and all(isinstance(item, str) and item in CAPABILITIES for item in recorded)
        and required_capabilities(manifest) <= CAPABILITIES
    )


def compatible_previous_sdk(manifest: dict, specifier: SpecifierSet) -> bool:
    # Older manifests predate SDK metadata. Only consider releases that could
    # have published their actual interface and satisfied the original pin.
    required = required_capabilities(manifest) | set(
        manifest.get("required_capabilities", ())
    )
    return any(
        manifest.get("sdk_version", version) == version
        and version in specifier
        and required <= capabilities
        for version, capabilities in _COMPATIBLE.items()
    )


def incompatible_sdk_constraint(dependencies: list[str] | None) -> str | None:
    """Return only the version constraint for display, never a dependency URL."""
    for raw in dependencies or ():
        try:
            requirement = Requirement(raw)
        except (InvalidRequirement, TypeError):
            continue
        if (
            canonicalize_name(requirement.name) == "pyscripts-hook"
            and (not requirement.marker or requirement.marker.evaluate())
            and SDK_VERSION not in requirement.specifier
        ):
            return str(requirement.specifier)
    return None
