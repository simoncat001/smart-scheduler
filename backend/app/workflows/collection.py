"""Validate passive collection ownership without accessing the referenced source."""

from app.schemas import DataPackageCreate


def validate_collection_outputs(command, spec, outputs):
    if spec.type != "data_collect":
        return
    if len(outputs) != 1:
        raise ValueError("collection requires one package result")
    package = next(iter(outputs.values()))
    if not isinstance(package, dict):
        raise ValueError("collection result must be a package reference")
    context = command.payload["execution_context"]
    identities = {"run_id": command.run_id, "instrument_code": spec.config["instrument_code"],
                  "sample_id": context.get("sample_id"), "experiment_batch_id": context.get("experiment_batch_id")}
    if spec.config.get("component_id") is not None:
        identities["component_id"] = spec.config["component_id"]
    if any(package.get(key) != value for key, value in identities.items()):
        raise ValueError("collection package belongs to another run/sample/instrument")
    request = DataPackageCreate.model_validate(package)
    if any(request.metadata.get(key) != spec.config[key] for key in ("source_kind", "source_id")):
        raise ValueError("collection package belongs to another configured source")
    if not request.standard_data_ref and not request.manage_db_record_id:
        raise ValueError("collection package lacks an artifact/record reference")
    checksum = request.standard_data_ref.get("sha256")
    if checksum is not None and (not isinstance(checksum, str) or len(checksum) != 64 or
                                 any(char not in "0123456789abcdefABCDEF" for char in checksum)):
        raise ValueError("collection artifact checksum is invalid")
