from app.workflows.definitions import validate_graph
from app.workflows.templates import default_materials_graph
import pytest


def test_business_template_is_valid_and_explicitly_simulated():
    from app.workflows.templates import experiment_collect_parse_graph
    graph = experiment_collect_parse_graph()
    validate_graph(graph)
    assert graph.messaging_version == 2
    assert [node.type for node in graph.nodes] == ["instrument_task", "data_collect", "data_parse"]
    assert [node.executor.gateway_id for node in graph.nodes] == ["device-01", "collector-01", "parser-01"]
    assert graph.nodes[0].executor.adapter_id == "simulator"
    assert graph.nodes[1].executor.adapter_id == "simulator"
    assert graph.nodes[2].executor.adapter_id == "manage_db"
    assert graph.nodes[1].config["source_id"] == "xrd-store"
    assert default_materials_graph().messaging_version == 1


@pytest.mark.parametrize("direction", ["inputs", "outputs"])
def test_collector_missing_required_port_is_not_publishable(direction):
    from app.workflows.templates import experiment_collect_parse_graph
    graph = experiment_collect_parse_graph()
    setattr(graph.nodes[1], direction, {})
    graph.edges = [edge for edge in graph.edges if not (direction == "inputs" and edge.target == "collect")
                   and not (direction == "outputs" and edge.source == "collect")]
    if direction == "outputs":
        graph.nodes = graph.nodes[:2]
        del graph.positions["parse"]
    with pytest.raises(ValueError, match="collect"):
        validate_graph(graph)
