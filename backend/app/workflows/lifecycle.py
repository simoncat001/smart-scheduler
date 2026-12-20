"""Internal collection phases derived exclusively from the command snapshot."""


def requires_collection(command) -> bool:
    policy = command.payload.get("completion_policy")
    if policy is None:
        return False
    operation, node_type = command.payload.get("operation"), command.payload.get("node_type")
    if (policy != "collection" or type(command.payload.get("messaging_version")) is not int or
            command.payload["messaging_version"] != 2 or
            not isinstance(operation, str) or operation not in {"experiment.execute", "data.parse"} or
            command.message_type == "command.execute" and (not isinstance(node_type, str) or node_type not in {"instrument_task", "data_parse"})):
        raise ValueError("invalid pinned collection lifecycle")
    return True


def expected_business_event(command, kind: str) -> str:
    from app.workflows.protocol import business_event, command_operation

    operation = command_operation(command)
    if requires_collection(command):
        if kind == "node.collecting":
            return "data.collect.started"
        if kind == "node.completed":
            return "data.collect.completed"
    if kind == "node.collecting":
        raise ValueError("collecting requires the pinned collection lifecycle")
    return business_event(operation, kind)


def validate_result_scope(command, outputs: dict) -> None:
    context = command.payload["execution_context"]
    expected = {"run_id": command.run_id, "sample_id": context.get("sample_id"),
                "experiment_batch_id": context.get("experiment_batch_id")}
    for result in outputs.values():
        if isinstance(result, dict) and any(key in result and result[key] != value for key, value in expected.items()):
            raise ValueError("collected result belongs to another run/sample/batch")
        if isinstance(result, dict) and command.payload.get("node_type") == "data_parse" and "source_artifact_id" in result:
            for package in command.payload["inputs"].values():
                if isinstance(package, dict) and isinstance(package.get("artifact_ref"), dict) and result["source_artifact_id"] != package["artifact_ref"].get("artifact_id"):
                    raise ValueError("parser result belongs to another source artifact")
