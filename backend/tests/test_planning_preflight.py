"""Dry runs must not publish drafts, enqueue commands, or assume access to a device."""
from datetime import timedelta

from sqlalchemy import func, select

from app.workflows.models import PlanningDecision, PlanningQueue, WorkflowDefinition, WorkflowVersion
from test_planning_api import BASE, PREP, board, client, configure, start
from workflow_fixtures import NOW, material_graph, outboxes


def preflight(client, graph=None, expected=200, **options):
    graph = graph if graph is not None else material_graph().model_dump(mode="json", by_alias=True)
    response = client.post(BASE + "/preflight", json={"graph": graph, **options})
    assert response.status_code == expected, response.text
    return response.json()


def counts(client):
    with client.app.state.database.session_factory() as session:
        return [len(outboxes(session)), *[session.scalar(select(func.count()).select_from(model))
                                         for model in (WorkflowDefinition, WorkflowVersion, PlanningQueue, PlanningDecision)]]


def test_read_only_draft_preflight_handles_parallel_joins_unmanaged_and_compute(client):
    data = preflight(client)
    nodes = {n["id"]: n for n in data["nodes"]}
    assert data["end"] == 180 and data["waiting"] == 0
    assert data["unmanaged"] == 4 and data["managed"] == 0
    assert nodes["gate"]["duration"] == 0 and nodes["gate"]["start"] == 120
    assert nodes["parse"]["kind"] == "compute" and nodes["parse"]["source"] == "timeout"
    assert nodes["xrd"]["start"] == nodes["eds"]["start"] == nodes["nanoindentation"]["start"] == 60
    assert data["impact"] == [] and "token" not in data
    assert not any(counts(client))
    preflight(client, delay_minutes=-1, expected=422)
    graph = material_graph().model_dump(mode="json", by_alias=True)
    graph["edges"][0]["target"] = "missing"
    preflight(client, graph, expected=400)


def test_preflight_matches_worker_queue_and_suggests_start_when_slot_is_free(client):
    configure(client)
    configure(client, key="xrd", instrument_code="xrd", managed=False)
    start(client)
    start(client)
    before = counts(client)
    data = preflight(client)
    assert data["managed"] == 1 and data["unmanaged"] == 3
    assert (data["end"], data["waiting"], data["impact"]) == (300, 120, [])
    assert data["nodes"][0]["resource_id"] == "sputter"
    assert data["nodes"][0]["wait"] == 120
    assert data["suggestion"]["delay_minutes"] == 120
    later = preflight(client, delay_minutes=120)
    assert later["end"] == data["end"] and later["waiting"] == 0 and later["suggestion"] is None
    assert counts(client) == before


def test_new_flow_can_delay_existing_work_and_suggests_a_verified_alternative(client):
    configure(client)
    start(client)
    other = start(client)
    with client.app.state.database.session_factory.begin() as session:
        row = session.scalar(select(PlanningQueue))
        row.priority, row.deadline_at = 1, NOW + timedelta(minutes=140)
    original = board(client)
    before = counts(client)
    result = preflight(client)
    assert result["end"] == 240
    change, = result["impact"]
    assert change["run_id"] == other and change["delay"] == 60 and change["newly_late"]
    delay = result["suggestion"]["delay_minutes"]
    assert 60 < delay <= 120
    again = preflight(client, delay_minutes=delay)
    assert again["impact"] == [] and again["end"] == result["suggestion"]["end"]
    assert board(client)["revision"] == original["revision"] and counts(client) == before


def test_indeterminate_or_blocked_preflight_never_invents_a_finish(client):
    configure(client, status="maintenance")
    data = preflight(client)
    assert data["end"] is None and data["suggestion"] is None
    assert all(n["end"] is None for n in data["nodes"])
    assert "维护" in data["nodes"][0]["reason"] and "上游" in data["nodes"][-1]["reason"]
    approval = preflight(client, {"nodes": [{"id": "wait", "label": "复核", "type": "manual_approval"}]})
    assert approval["end"] is None and "审批" in approval["nodes"][0]["reason"]
    assert not any(counts(client))


def test_suggestions_match_existing_routes_including_wildcards_and_exclude_private_fields(client):
    graph = material_graph()
    graph.nodes[0].config["component_id"] = "not-for-output"
    graph.nodes[0].runtime_params = {"sensitive": 123}
    start(client, graph)
    start(client, graph)
    def suggestions():
        result = client.get(BASE + "/device-suggestions")
        assert result.status_code == 200, result.text
        assert "not-for-output" not in result.text and "sensitive" not in result.text
        return result.json()["suggestions"]
    items = suggestions()
    assert {i["instrument_code"] for i in items} == {PREP, "xrd", "eds", "nanoindentation"}
    assert len(items) == len({i["id"] for i in items}) == 4
    assert items[0]["gateway_id"] == "device-gateway" and items[0]["adapter_id"] == "simulator"
    assert items[0]["workflow_name"] == "Test workflow"
    assert all(i["managed"] is False and i["capacity"] == 1 for i in items)
    configure(client, key="xrd", managed=False)
    remaining = suggestions()
    assert len(remaining) == 3 and all(i["instrument_code"] != PREP and i["id"] != "xrd" for i in remaining)
    assert "not-for-output" not in str(preflight(client, graph.model_dump(mode="json", by_alias=True)))


def test_preflight_shares_wildcard_capacity_across_parallel_nodes(client):
    start(client)
    configure(client, instrument_code="", managed=False)
    assert client.get(BASE + "/device-suggestions").json()["suggestions"] == []
    # A new route on this adapter must not bypass the registration just because its code differs.
    assert preflight(client)["unmanaged"] == 4


def test_wildcard_with_managed_capacity_serializes_parallel_characterization(client):
    configure(client, instrument_code="")
    data = preflight(client)
    assert (data["managed"], data["end"], data["waiting"]) == (4, 300, 180)
    assert data["suggestion"] is None
    assert not any(counts(client))
