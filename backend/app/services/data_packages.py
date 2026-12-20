"""Prepare and project data packages for HTTP uploads and workflow adapters."""
from __future__ import annotations

from datetime import datetime
import json
import logging
from typing import Any

from app.config import get_settings
from app.materials import measured_composition_from_observation
from app.models import DataPackage
from app.schemas import DataPackageCreate
from app.services.exceptions import ConflictError
from app.services.manage_db_client import ManageDbClient, ManageDbClientError, ManageDbRecord
from app.services.manage_db_raw_parser import ManageDbRawParser


VALIDATED_STATUSES = {"validated", "accepted", "ready", "synced"}
PARSE_REQUIRED_FIELDS = {
    "xrd": "xrd_phase",
    "eds": "measured_composition_at_percent",
    "nanoindentation": "hardness_gpa",
}
logger = logging.getLogger(__name__)


def _dump_json(value: Any) -> str:
    return json.dumps(value or {}, separators=(",", ":"), sort_keys=True)


def _load_json(value: str | None) -> dict[str, Any]:
    if not value:
        return {}
    return json.loads(value)


def _reference_projection(payload: DataPackageCreate) -> dict[str, Any]:
    source_ref = payload.standard_data_ref if isinstance(payload.standard_data_ref, dict) else {}
    projected: dict[str, Any] = {}
    system = source_ref.get("system")
    if isinstance(system, str) and system:
        projected["system"] = system
    elif payload.manage_db_record_id:
        projected["system"] = "manage_db"

    for key in ("base_url", "resource_path", "lookup_url"):
        value = source_ref.get(key)
        if isinstance(value, str) and value:
            projected[key] = value

    record_id = source_ref.get("record_id")
    if isinstance(record_id, str) and record_id:
        projected["record_id"] = record_id
    if payload.manage_db_record_id:
        projected["record_id"] = payload.manage_db_record_id
        projected["manage_db_record_id"] = payload.manage_db_record_id
    if payload.template_id:
        projected["template_id"] = payload.template_id
    if payload.template_version:
        projected["template_version"] = payload.template_version
    if payload.validation_status:
        projected["validation_status"] = payload.validation_status
    return projected


def has_manage_db_reference(payload: DataPackageCreate) -> bool:
    standard_ref = _reference_projection(payload)
    return bool(standard_ref.get("record_id") or standard_ref.get("lookup_url"))


def _compact_mapping(data: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value
        for key, value in data.items()
        if value not in (None, "", {})
    }


def _deep_merge_dicts(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in patch.items():
        existing = merged.get(key)
        if isinstance(existing, dict) and isinstance(value, dict):
            merged[key] = _deep_merge_dicts(existing, value)
        else:
            merged[key] = value
    return merged


def _merge_observation_layers(*layers: dict[str, Any] | None) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for layer in layers:
        if isinstance(layer, dict) and layer:
            merged = _deep_merge_dicts(merged, layer)
    return merged


def _derive_scheduler_observation_from_manage_db(
    instrument_code: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    direct = payload.get("scheduler_observation")
    if isinstance(direct, dict) and direct:
        return dict(direct)

    if instrument_code == "magnetron_sputtering":
        return _compact_mapping(
            {
                "deposition_sample_id": payload.get("deposition_sample_id")
                or payload.get("sample_id"),
                "sputter_run_id": payload.get("sputter_run_id") or payload.get("run_id"),
                "deposition_completed": payload.get("deposition_completed"),
                "deposition_note": payload.get("deposition_note") or payload.get("note"),
            }
        )

    if instrument_code == "xrd":
        return _compact_mapping(
            {
                "xrd_phase": payload.get("xrd_phase"),
                "xrd_note": payload.get("xrd_note") or payload.get("note"),
                "xrd_pattern_file": payload.get("xrd_pattern_file"),
                "xrd_low_angle_file": payload.get("xrd_low_angle_file"),
                "xrd_high_angle_file": payload.get("xrd_high_angle_file"),
                "xrd_sample_id": payload.get("xrd_sample_id") or payload.get("sample_id"),
                "xrd_data_dir": payload.get("xrd_data_dir"),
            }
        )

    if instrument_code == "eds":
        measured = payload.get("measured_composition_at_percent")
        observation = {
            "eds_note": payload.get("eds_note") or payload.get("note"),
        }
        if isinstance(measured, dict) and measured:
            observation["measured_composition_at_percent"] = measured
        else:
            for key in ("eds_ti_at", "eds_zr_at", "eds_nb_at", "eds_v_at"):
                observation[key] = payload.get(key)
        return _compact_mapping(observation)

    if instrument_code == "nanoindentation":
        return _compact_mapping(
            {
                "hardness_gpa": payload.get("hardness_gpa"),
                "hardness_std_gpa": payload.get("hardness_std_gpa"),
                "indentation_note": payload.get("indentation_note") or payload.get("note"),
            }
        )

    return {}


def _merge_standard_ref_with_live_record(
    standard_ref: dict[str, Any],
    manage_db_record: ManageDbRecord | None,
) -> dict[str, Any]:
    merged = dict(standard_ref)
    if manage_db_record is None:
        return merged
    merged.setdefault("system", "manage_db")
    merged["record_id"] = manage_db_record.record_id
    merged["manage_db_record_id"] = manage_db_record.record_id
    if manage_db_record.base_url:
        merged.setdefault("base_url", manage_db_record.base_url)
    merged["lookup_url"] = manage_db_record.source_url
    return merged


def _has_required_scheduler_observation(
    instrument_code: str,
    observation: dict[str, Any],
) -> bool:
    if not isinstance(observation, dict) or not observation:
        return False
    if instrument_code == "eds":
        return measured_composition_from_observation(observation) is not None

    required_field = PARSE_REQUIRED_FIELDS.get(instrument_code)
    if not required_field:
        return True
    value = observation.get(required_field)
    return value not in (None, "", {})


def apply_data_package_snapshot(
    data_package: DataPackage,
    *,
    standard_ref: dict[str, Any],
    scheduler_observation: dict[str, Any],
    manage_db_record: ManageDbRecord | None,
    fetched_at: datetime,
) -> None:
    mode = "manage_db_live" if manage_db_record is not None else "reference_only"
    metadata_summary = {
        "mode": mode,
        "template_id": data_package.template_id,
        "template_version": data_package.template_version,
        "manage_db_record_id": data_package.manage_db_record_id,
        "validation_status": data_package.validation_status,
        "has_scheduler_observation": bool(scheduler_observation),
    }
    log_projection = {
        "mode": mode,
        "package_kind": data_package.package_kind,
        "instrument_code": data_package.instrument_code,
        "note": data_package.note,
    }
    if manage_db_record is None:
        result_projection = scheduler_observation or _load_json(data_package.result_data_json)
    else:
        fetch = {"fetched_at": fetched_at.isoformat(), "source_url": manage_db_record.source_url}
        metadata_summary["live_fetch"] = {"record_id": manage_db_record.record_id, **fetch}
        result_projection = manage_db_record.payload
        for key in ("template_name", "review_status"):
            if result_projection.get(key):
                metadata_summary[key] = result_projection[key]
        log_projection.update(fetch)
    data_package.raw_files_json = "{}"
    data_package.metadata_json = _dump_json(metadata_summary)
    data_package.process_data_json = "{}"
    data_package.result_data_json = _dump_json(result_projection)
    data_package.log_data_json = _dump_json(log_projection)
    data_package.scheduler_observation_json = _dump_json(scheduler_observation)
    data_package.standard_data_ref_json = _dump_json(
        _merge_standard_ref_with_live_record(standard_ref, manage_db_record)
    )
    data_package.updated_at = fetched_at


def _fetch_record(record_id, standard_ref, settings):
    if not (record_id or standard_ref.get("record_id") or standard_ref.get("lookup_url")):
        return None
    return ManageDbClient(settings).fetch_development_data(record_id=record_id or None, standard_ref=standard_ref)


def _record_observation(record, *, instrument_code, sample_id, experiment_batch_id, settings, existing=None):
    derived = _derive_scheduler_observation_from_manage_db(instrument_code, record.payload)
    parsed = ManageDbRawParser(settings).parse_record(
        record, instrument_code=instrument_code, sample_id=sample_id, experiment_batch_id=experiment_batch_id,
    )
    return _merge_observation_layers(existing, derived, parsed.summary_observation if parsed is not None else None)


def prepare_data_package(payload: DataPackageCreate, *, experiment_batch_id=None, settings=None):
    """Existing Manage DB parsing, independent of any SQLAlchemy session or locks."""
    standard_ref = _reference_projection(payload)
    settings = settings or get_settings()
    strict_parsing = payload.validation_status in VALIDATED_STATUSES and payload.instrument_code in PARSE_REQUIRED_FIELDS
    live_record = None
    live_fetch_error = None
    observation = {}
    try:
        live_record = _fetch_record(payload.manage_db_record_id, standard_ref, settings)
    except ManageDbClientError as error:
        live_fetch_error = error
        if not strict_parsing:
            logger.warning("manage_db live fetch skipped: %s", error)
    if live_record is not None:
        observation = _record_observation(
            live_record, instrument_code=payload.instrument_code, sample_id=payload.sample_id,
            experiment_batch_id=payload.experiment_batch_id or experiment_batch_id, settings=settings,
        )
    observation = _merge_observation_layers(observation, payload.scheduler_observation)
    if strict_parsing and not _has_required_scheduler_observation(payload.instrument_code, observation):
        required = PARSE_REQUIRED_FIELDS[payload.instrument_code]
        if live_fetch_error is not None:
            raise ConflictError("validated " + f"{payload.instrument_code} data package could not fetch manage_db record "
                                f"{payload.manage_db_record_id or standard_ref.get('record_id')}: {live_fetch_error}")
        if live_record is None:
            raise ConflictError(f"validated {payload.instrument_code} data package is missing a usable manage_db record reference; "
                                f"required parsed field {required} was not produced")
        raise ConflictError(f"validated {payload.instrument_code} data package did not produce required parsed field "
                            f"{required} from manage_db record {live_record.record_id}")
    return standard_ref, observation, live_record


def refresh_data_package_snapshot(data_package: DataPackage, *, fetched_at: datetime) -> dict[str, Any] | None:
    """Refresh a stored reference and return its observation when the snapshot changes."""
    settings = get_settings()
    standard_ref = _load_json(data_package.standard_data_ref_json)
    try:
        live_record = _fetch_record(data_package.manage_db_record_id, standard_ref, settings)
    except ManageDbClientError as error:
        logger.warning("manage_db live fetch skipped: %s", error)
        return None
    if live_record is None:
        return None
    existing = _load_json(data_package.scheduler_observation_json)
    observation = _record_observation(
        live_record, instrument_code=data_package.instrument_code, sample_id=data_package.sample_id,
        experiment_batch_id=data_package.experiment_batch_id, settings=settings, existing=existing,
    )
    if (
        _load_json(data_package.result_data_json) == live_record.payload
        and standard_ref == _merge_standard_ref_with_live_record(standard_ref, live_record)
        and observation == existing
    ):
        return None
    apply_data_package_snapshot(
        data_package, standard_ref=standard_ref, scheduler_observation=observation,
        manage_db_record=live_record, fetched_at=fetched_at,
    )
    return observation
