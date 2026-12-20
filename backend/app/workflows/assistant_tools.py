"""Bind the scheduler's read-only tools to the authorized snapshot for one turn."""
from functools import lru_cache


def _evidence(snapshot):
    records = [snapshot["run"], *snapshot["nodes"], *snapshot["packages"]]
    return {record["id"]: record for record in records}


def _lookup(records, arguments):
    record = records.get(arguments["id"])
    return {"found": record is not None, "record": record}


@lru_cache(maxsize=1)
def _catalog():
    from app.assistant_runtime.tooling import ReadTool, ReadToolCatalog

    schema = {"type": "object", "properties": {"id": {"type": "string"}},
              "required": ["id"], "additionalProperties": False}
    return ReadToolCatalog([
        ReadTool("get_run_evidence", "按本轮证据 id 查看节点、最近尝试、数据包或运行摘要。",
                 schema, _evidence, _lookup, parallel_safe=True),
        ReadTool("get_workflow_template", "按模板 id 查询当前模板的节点与连线。",
                 schema, lambda snapshot: snapshot["templates"], _lookup, parallel_safe=True),
        ReadTool("get_node_schema", "按节点类型 id 查询可用字段与适配器。",
                 schema, lambda snapshot: snapshot["node_types"], _lookup, parallel_safe=True),
    ])


def workflow_tools(payload):
    allowed = ("get_run_evidence",) if "run" in payload else ("get_workflow_template", "get_node_schema")
    return _catalog().bind(payload, allowed=allowed)
