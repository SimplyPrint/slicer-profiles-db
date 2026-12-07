from __future__ import annotations

from enum import Enum
from functools import cache
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field, PrivateAttr


class SlicerType(str, Enum):
    BAMBUSTUDIO = "bambustudio"
    ORCASLICER = "orcaslicer"
    CREALITYPRINT = "crealityprint"
    PRUSASLICER = "prusaslicer"
    CURA = "cura"
    KIRIMOTO = "kirimoto"
    ELEGOOSLICER = "elegooslicer"
    ANYCUBICSLICER = "anycubicslicer"
    QIDISTUDIO = "qidistudio"
    SUPERSLICER = "superslicer"


class ProfileType(str, Enum):
    FILAMENT = "filament"
    MACHINE = "machine"
    MACHINE_MODEL = "machine_model"
    PRINT = "print"


@cache
def _version_key(v: str) -> tuple[int, ...]:
    """Convert a version string to a comparable tuple of ints.

    Splits on '.', '-', '_' and converts each part to int (non-numeric → 0).
    This is the single source of truth for version ordering throughout the
    slicer module.  Imported here so StoredProfile can use it without
    depending on versions.py (which imports models.py).
    """
    import re

    normalized = v.removeprefix("version_").removeprefix("v")
    match = re.fullmatch(r"(\d+(?:\.\d+){1,3})(?:-(alpha|beta|rc)(\d+))?", normalized)
    if match:
        core = tuple(int(part) for part in match.group(1).split("."))
        core = (*core, *(0 for _ in range(4 - len(core))))
        stage = match.group(2)
        return (
            *core,
            {None: 4, "rc": 3, "beta": 2, "alpha": 1}[stage],
            int(match.group(3) or 0),
        )

    parts: list[int] = []
    for part in re.split(r"[.\-_]", normalized):
        try:
            parts.append(int(part))
        except ValueError:
            parts.append(0)
    return tuple(parts)


class ParsedProfile(BaseModel):
    """
    Raw parsed output from a slicer parser.
    Represents one profile file as-is, before versioning.
    """

    model_config = {"arbitrary_types_allowed": True}

    slicer: SlicerType
    profile_type: ProfileType
    name: str
    vendor: str
    settings: dict[str, Any]
    source_path: Path | None = None

    filament_id: str | None = None
    setting_id: str | None = None
    filament_type: str | None = None
    filament_settings_id: str | None = None
    # Stable identifier from the upstream slicer resource.  Display names are
    # not identifiers in Cura (multiple quality/material resources commonly
    # share one), so parsers should populate this whenever the source has one.
    native_id: str | None = None
    # Optional persistent identity used when an upstream format allows several
    # same-named profiles with different evaluated values or compatibility.
    storage_key: str | None = None
    # Non-engine metadata used to compose and trace a profile.  Keeping this
    # separate prevents identifiers and compatibility hints from leaking into
    # the settings sent to a slicer process.
    context: dict[str, Any] = Field(default_factory=dict)
    # Flat setting-key -> runtime-scope map.  Tool scopes use the generic
    # ``extruder.N`` form; a slicer adapter may support only a subset at run time.
    setting_scopes: dict[str, str] = Field(default_factory=dict)


class StoredProfile(BaseModel):
    """
    The persistent intermediate format.
    Settings are versioned: { key: { version: value } }.
    """

    slicer: str
    profile_type: str
    name: str
    vendor: str
    first_seen: str
    last_seen: str
    filament_id: str | None = None
    setting_id: str | None = None
    renamed_from: str | None = None
    filament_type: str | None = None
    native_id: str | None = None
    storage_key: str | None = None
    context: dict[str, Any] = Field(default_factory=dict)
    setting_scopes: dict[str, str] = Field(default_factory=dict)
    settings: dict[str, dict[str, Any]] = Field(default_factory=dict)
    _evaluated: dict[str, dict[str, Any]] = PrivateAttr(default_factory=dict)
    _guarded: dict[str, dict[str, Any]] = PrivateAttr(default_factory=dict)

    def get_latest(self, key: str) -> Any:
        """Get the most recent value for a setting key."""
        versions = self.settings.get(key)
        if not versions:
            return None
        return list(versions.values())[-1]

    def get_at_version(self, key: str, version: str) -> Any:
        """Get the value of a setting at a specific version.

        Walks all version entries for the key and returns the value from
        the latest version that is <= the requested version (using semantic
        comparison via ``_version_key``).
        """
        versions = self.settings.get(key)
        if not versions:
            return None
        target = _version_key(version)
        result = None
        for ver, val in versions.items():
            if _version_key(ver) <= target:
                result = val
        return result

    def changed_settings(
        self, from_version: str, to_version: str
    ) -> dict[str, tuple[Any, Any]]:
        """Return settings that changed between two versions: { key: (old_value, new_value) }."""
        changes: dict[str, tuple[Any, Any]] = {}
        for key in self.settings:
            old_val = self.get_at_version(key, from_version)
            new_val = self.get_at_version(key, to_version)
            if old_val != new_val:
                changes[key] = (old_val, new_val)
        return changes

    def evaluate(self, version: str) -> dict[str, Any]:
        """Snapshot all settings at a specific version.

        Returns a flat ``{key: value}`` dict representing this profile's
        state at the given version.  Keys whose first recorded version is
        after the requested version are omitted.
        """
        cached = self._evaluated.get(version)
        if cached is not None:
            return cached

        target = _version_key(version)
        snapshot: dict[str, Any] = {}
        for key, versions in self.settings.items():
            value = None
            found = False
            for ver, val in versions.items():
                if _version_key(ver) <= target:
                    value = val
                    found = True
            # ``None`` is the store's tombstone for settings removed in a
            # later slicer release.  Omit tombstoned keys from snapshots.
            if found and value is not None:
                snapshot[key] = value
        self._evaluated[version] = snapshot
        return snapshot

    def evaluate_at_or_before(self, version: str) -> dict[str, Any]:
        """Evaluate the newest stored snapshot not newer than ``version``."""
        cached = self._guarded.get(version)
        if cached is not None:
            return cached

        target = _version_key(version)
        versions = {
            candidate
            for history in self.settings.values()
            for candidate in history
            if _version_key(candidate) <= target
        }
        snapshot = self.evaluate(max(versions, key=_version_key)) if versions else {}
        self._guarded[version] = snapshot
        return snapshot


class IngestionReport(BaseModel):
    """Result of ingesting a new slicer version into the store."""

    slicer: SlicerType
    version: str
    profiles_processed: int
    added: list[str] = Field(default_factory=list)
    removed: list[str] = Field(default_factory=list)
    changed: dict[str, list[str]] = Field(default_factory=dict)
    unchanged: int = 0


class SourceConfig(BaseModel):
    """Configuration for a slicer's profile source."""

    slicer: SlicerType
    github_repo: str  # "bambulab/BambuStudio"
    profile_path_in_repo: str = ""  # "resources/profiles"
    branch: str | None = None  # for repos using branch HEAD (PrusaSlicer)
    tag_pattern: str | None = None  # regex to filter tags
    ini_bundle: bool = False  # True for PrusaSlicer
    filament_library_name: str | None = None  # "OrcaFilamentLibrary"
    nightly_branch: str = "main"  # branch to use for nightly builds
    min_version: str | None = None  # minimum version to ingest (normalized)
    profile_type_dirs: dict[ProfileType, str] = Field(default_factory=dict)
    additional_repos: list[str] = Field(default_factory=list)
    evaluated_profile_bundle_index: str | None = None
    runtime_version_guard: bool = False
    # Each tagged release ships the slicer's whole profile catalogue, so a
    # profile missing from one was removed (or renamed or moved) upstream.
    complete_releases: bool = False


class VersionInfo(BaseModel):
    """A normalized slicer version."""

    raw: str  # "v02.05.00.66"
    normalized: str  # "02.05.00.66"
    slicer: SlicerType


class DownloadResult(BaseModel):
    """Result of downloading and extracting slicer profiles."""

    model_config = {"arbitrary_types_allowed": True}

    slicer: SlicerType
    version: VersionInfo
    extracted_dir: Path
    profile_types_found: list[ProfileType] = Field(default_factory=list)
