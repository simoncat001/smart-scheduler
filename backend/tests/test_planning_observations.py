from datetime import timedelta
import json
from uuid import uuid4

import pytest

from app.database import Database
from app.models import Execution
from app.workflows.models import NodeAttempt, NodeRun, WorkflowListDeletion, WorkflowRun
from app.workflows.planning_observations import observations
from workflow_fixtures import NOW, make_execution, recorded_queries


@pytest.fixture()
def history(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'observations.db'}")
    database.create_schema()
    with database.session_factory() as session:
        execution, version = make_execution(session)
        yield session, execution.schedule_id, version
    database.dispose()


def add(history, number, *, node="nanoindentation", version=None, output=None, params=None,
        adapter="kafka_gateway", snapshot=None, status="completed", attempt=1, current=1):
    session, schedule_id, default_version = history
    version = version or default_version
    run_id, node_run_id, command_id = (str(uuid4()) for _ in range(3))
    session.add(Execution(id=run_id, schedule_id=schedule_id, scheduled_for=NOW, dispatched_at=NOW))
    session.add(WorkflowRun(execution_id=run_id, workflow_version_id=version.id, status="completed"))
    session.add(NodeRun(id=node_run_id, node_id=node, run_id=run_id, status="completed", attempt=current))
    payload = {
        "node_type": "instrument_task",
        "execution_context": {"run_id": run_id, "sample_id": f"S-{number}"},
    }
    if snapshot is not None:
        payload["execution_context"]["resolved_runtime_params"] = snapshot
    else:
        payload["runtime_params"] = {"settings": {"power": number}}
    if params is not None:
        payload["runtime_params"] = params
    command = {"run_id": run_id, "command_id": command_id, "node_id": node, "node_run_id": node_run_id,
               "workflow_version_id": version.id, "attempt": attempt, "adapter_id": adapter, "payload": payload}
    record = NodeAttempt(node_run_id=node_run_id, attempt=attempt, status=status, command_id=command_id,
                         completed_at=NOW + timedelta(minutes=number), command_json=json.dumps(command),
                         outputs_json=json.dumps(output if output is not None else {
                             "result": {"sample_id": f"S-{number}", "metrics": {"hardness": number / 10}},
                         }))
    session.add(record)
    return record, run_id


def test_current_completed_attempt_reads_one_parameter_source_and_nested_outputs(history):
    session, _, _ = history
    add(history, 10)
    add(history, 20, snapshot={"nanoindentation": {"settings": {"power": 21}}, "xrd": {"power": 200}})
    add(history, 30, snapshot={"xrd": {"settings": {"power": 300}}})
    add(history, 40, status="failed")
    add(history, 50, current=2)
    add(history, 60, snapshot={"nanoindentation": {"settings": {"power": 61}}},
        params={"settings": {"power": 60}})
    session.flush()
    assert observations(session, "result.metrics.hardness", ["settings.power"]) == [
        {"parameters": {"settings.power": 21}, "value": 2},
        {"parameters": {"settings.power": 10}, "value": 1},
    ]
    assert observations(session, "hardness", ["power", "missing"]) == []
    assert observations(session, "missing", ["power"]) == []


def test_most_recent_scope_and_explicit_workflow_or_node_never_mix(history):
    session, _, first = history
    _, second = make_execution(session)
    add(history, 10, output={"result": {"hardness": 1, "unit": "MPa"}})
    add(history, 20, output={"result": {"hardness": 2, "unit": "GPa"}})
    add(history, 30, node="xrd")
    add(history, 40, version=second)
    add(history, 50, version=second, output={"alternative": {"hardness": 5}})
    session.flush()
    assert observations(session, "hardness", ["power"]) == [{"parameters": {"power": 50}, "value": 5}]
    assert observations(session, "xrd:hardness", ["power"]) == [{"parameters": {"power": 30}, "value": 3}]
    field = f"{first.definition_id}/nanoindentation:result.hardness"
    assert observations(session, field, ["power"]) == [{"parameters": {"power": 20}, "value": 2}]
    assert observations(session, f"{second.definition_id}/xrd:hardness", ["power"]) == []
    assert observations(session, f"{second.definition_id}/:hardness", ["power"]) == []
    assert observations(session, "/xrd:hardness", ["power"]) == []


def test_ignore_untrusted_ambiguous_nonnumeric_and_mismatched_rows(history):
    session, _, version = history
    for i, output in enumerate([
        {"a": {"hardness": 1}, "b": {"hardness": 2}},
        {"samples": [{"hardness": 2}, {"hardness": 3}]},
        {"result": {"hardness": 1, "sample_id": "unrelated"}},
        {"result": {"hardness": 1, "run_id": "unrelated"}},
        {"result": {"hardness": 1, "metadata": {"simulated": True}}},
        {"result": {"hardness": 1, "validation_status": "rejected"}},
        {"result": {"hardness": True}}, {"hardness": float("nan")}, {"hardness": "42"},
    ]):
        add(history, i, output=output)
    add(history, 21, adapter="simulator")
    add(history, 22, params={"power": False})
    add(history, 23, params={"settings": {"power": 5, "sample_id": "other"}})
    add(history, 24)[0].command_json = "{"
    add(history, 25)[0].outputs_json = "invalid"
    record, _ = add(history, 26)
    record.command_json = json.dumps({**json.loads(record.command_json), "node_id": "wrong"})
    for i, package in enumerate([{"metadata": {"simulated": True}}, {"sample_id": "wrong"}]):
        parsed, _ = add(history, 30 + i)
        command = json.loads(parsed.command_json)
        command["payload"].update(node_type="data_parse", inputs={"package": package})
        parsed.command_json = json.dumps(command)
    _, deleted = add(history, 27)
    session.add(WorkflowListDeletion(kind="run", entity_id=deleted, deleted_at=NOW))
    session.flush()
    assert observations(session, "hardness", ["power"]) == []
    assert observations(session, "a.hardness", ["power"]) == [{"parameters": {"power": 0}, "value": 1}]
    session.get(WorkflowListDeletion, ("workflow", version.definition_id)).deleted_at = NOW
    session.flush()
    assert observations(session, "a.hardness", ["power"]) == []


def test_query_streams_newest_200_matching_measurements_without_additional_reads(history):
    session, _, _ = history
    for i in range(201):
        add(history, i)
    add(history, 201, output={"other": 1})
    session.flush()
    with recorded_queries(session) as statements:
        rows = observations(session, "hardness", ["power"])
    assert len(statements) == 1 and len(rows) == 200
    assert rows[0] == {"parameters": {"power": 200}, "value": 20}
    assert rows[-1] == {"parameters": {"power": 1}, "value": 0.1}
