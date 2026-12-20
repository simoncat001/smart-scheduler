from __future__ import annotations

from app.workflows.schemas import WorkflowGraph


def ellipsometer_test_graph(experiment_gateway="ellipsometer-01", parser_gateway="ellipsometer-parser-01") -> WorkflowGraph:
    identities = {"run_id": {"type": "string", "minLength": 36, "maxLength": 36},
                  "sample_id": {"type": "string", "minLength": 1, "maxLength": 255},
                  "experiment_batch_id": {"type": "string", "minLength": 1, "maxLength": 255},
                  "instrument_code": {"const": "ellipsometer"}}
    package_schema = {"type": "object", "required": [*identities, "artifact_ref"],
        "properties": {**identities, "artifact_ref": {"type": "object", "required": ["artifact_id"],
            "properties": {"artifact_id": {"type": "string", "minLength": 1, "maxLength": 128}},
            "additionalProperties": False}, "metadata": {"type": "object"}}, "additionalProperties": False}
    result_schema = {"type": "object", "required": [*identities, "source_artifact_id", "parsed_data"],
        "properties": {**identities, "source_artifact_id": {"type": "string", "minLength": 1, "maxLength": 128},
                       "parsed_data": {"type": "object", "minProperties": 1}, "metadata": {"type": "object"}},
        "additionalProperties": False}
    return WorkflowGraph.model_validate({"messaging_version": 2, "nodes": [
        {"id": "experiment", "type": "instrument_task", "label": "椭偏仪实验执行", "completion_policy": "collection",
         "config": {"instrument_code": "ellipsometer"},
         "executor": {"kind": "device", "gateway_id": experiment_gateway, "adapter_id": "kafka_gateway"},
         "outputs": {"package": {"schema": package_schema}}},
        {"id": "parse", "type": "data_parse", "label": "椭偏仪数据解析", "completion_policy": "collection",
         "config": {"parser_id": "ellipsometer"},
         "executor": {"kind": "compute", "gateway_id": parser_gateway, "adapter_id": "kafka_gateway"},
         "inputs": {"package": {"schema": package_schema}}, "outputs": {"result": {"schema": result_schema}}},
    ], "edges": [{"source": "experiment", "target": "parse", "source_port": "package", "target_port": "package"}],
       "positions": {"experiment": {"x": 280, "y": 320}, "parse": {"x": 900, "y": 320}}})


def experiment_collect_parse_graph(device="device-01", collector="collector-01", parser="parser-01") -> WorkflowGraph:
    """Explicit simulation draft; real executors must replace simulator bindings."""
    port = {"schema": {"type": "object", "minProperties": 1}}
    return WorkflowGraph.model_validate({
        "messaging_version": 2,
        "nodes": [
            {"id": "experiment", "type": "instrument_task", "label": "执行实验",
             "config": {"instrument_code": "xrd"},
             "executor": {"kind": "device", "gateway_id": device, "adapter_id": "simulator"},
             "outputs": {"result": port}},
            {"id": "collect", "type": "data_collect", "label": "数据采集",
             "config": {"instrument_code": "xrd", "source_kind": "artifact", "source_id": "xrd-store"},
             "executor": {"kind": "device", "gateway_id": collector, "adapter_id": "simulator"},
             "inputs": {"experiment": port}, "outputs": {"package": port}},
            {"id": "parse", "type": "data_parse", "label": "数据解析",
             "config": {"parser_id": "manage_db"},
             "executor": {"kind": "compute", "gateway_id": parser, "adapter_id": "manage_db"},
             "inputs": {"package": port}, "outputs": {"result": port}},
        ],
        "edges": [
            {"source": "experiment", "target": "collect", "source_port": "result", "target_port": "experiment"},
            {"source": "collect", "target": "parse", "source_port": "package", "target_port": "package"},
        ],
        "positions": {"experiment": {"x": 160, "y": 240}, "collect": {"x": 480, "y": 240},
                      "parse": {"x": 800, "y": 240}},
    })


def default_materials_graph() -> WorkflowGraph:
    """Prepare a material sample, then join its characterization results."""
    result_schema = {"type": "object", "minProperties": 1}
    port = {"schema": result_schema}
    preparation = {
        "id": "magnetron_sputtering", "type": "instrument_task", "label": "磁控溅射制备",
        "config": {"instrument_code": "magnetron_sputtering"},
        "executor": {"kind": "device",
                     "gateway_id": "device-gateway", "adapter_id": "simulator"},
        "outputs": {"sample": port},
    }
    characterization = [
        {"id": node_id, "type": "data_upload", "label": label,
         "config": {"instrument_code": node_id},
         "executor": {"kind": "device",
                      "gateway_id": "device-gateway", "adapter_id": "simulator"},
         "inputs": {"sample": port}, "outputs": {"result": port}}
        for node_id, label in (
            ("xrd", "XRD表征结构"), ("eds", "EDS表征成分"),
            ("nanoindentation", "纳米压痕表征硬度"),
        )
    ]
    gate = {"id": "gate", "type": "join", "label": "表征实验完成门控",
            "inputs": {node["id"]: port for node in characterization},
            "outputs": {node["id"]: port for node in characterization}}
    edges = []
    for node in characterization:
        edges.extend([
            {"source": preparation["id"], "target": node["id"],
             "source_port": "sample", "target_port": "sample"},
            {"source": node["id"], "target": "gate", "source_port": "result", "target_port": node["id"]},
        ])
    return WorkflowGraph.model_validate({
        "nodes": [preparation, *characterization, gate], "edges": edges,
        "positions": {
            "magnetron_sputtering": {"x": 104, "y": 320},
            "xrd": {"x": 576, "y": 180}, "eds": {"x": 576, "y": 320},
            "nanoindentation": {"x": 576, "y": 460}, "gate": {"x": 1042, "y": 320},
        },
    })
