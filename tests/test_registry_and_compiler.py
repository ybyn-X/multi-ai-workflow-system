from pathlib import Path

import pytest
import yaml

from engine.env import expand_env
from engine.registry import Registry
from engine.schemas import WorkflowDef


def save_workflow(root, workflow):
    directory = root / "workflows" / workflow["id"]
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "workflow.yaml"
    source = yaml.safe_dump(workflow, sort_keys=False)
    path.write_text(source, encoding="utf-8")
    return source


@pytest.fixture
def catalog(tmp_path):
    config = tmp_path / "config"
    config.mkdir()
    (config / "models.yaml").write_text(
        'models:\n  default: { provider: mock, model: "${FLOWPLANE_TEST_MODEL:fallback}" }\n',
        encoding="utf-8",
    )
    (config / "datasources.yaml").write_text("datasources: {}\n", encoding="utf-8")
    wf = {
        "id": "greeting", "name": "Greeting",
        "state": {"name": {"type": "str"}, "greetings": {"type": "list", "reducer": "append"}},
        "input_fields": [{"name": "name", "label": "Name", "type": "text", "required": True}],
        "entry_point": "say_hello", "nodes": [{"id": "say_hello", "type": "python", "handler": "local.say_hello"}],
        "edges": [{"from": "say_hello", "to": "__end__"}],
    }
    save_workflow(tmp_path, wf)
    private = tmp_path / "workflows/greeting/nodes.py"
    private.write_text('def say_hello(state, ctx):\n    return {"greetings": ["Hi!"]}\n', encoding="utf-8")
    return tmp_path, wf, private


def test_shipped_configuration_and_assets():
    registry = Registry.load(Path(__file__).resolve().parents[1])
    assert {"mock", "default", "fast", "reasoning"} <= registry.models.keys()
    assert registry.datasources["sample_ecommerce"].read_only
    assert {"sql_expert", "insight_analyst", "report_polisher"} <= registry.agents.keys()
    assert "shared.format_data_report" in registry.shared_nodes
    assert registry.tools


def test_environment_and_snapshot_reload(catalog, monkeypatch):
    root, _, private = catalog
    monkeypatch.delenv("FLOWPLANE_TEST_MODEL", raising=False)
    (root / ".env").write_text("FLOWPLANE_TEST_MODEL=file-model\n", encoding="utf-8")
    first = Registry.load(root)
    assert first.models["default"].model == "file-model"
    assert first.sources["greeting"] == (private.parent / "workflow.yaml").read_text(encoding="utf-8")
    monkeypatch.setenv("FLOWPLANE_TEST_MODEL", "env-model")
    private.write_text(private.read_text(encoding="utf-8").replace("Hi!", "Hey"), encoding="utf-8")
    second = Registry.load(root)
    assert second.models["default"].model == "env-model"
    assert first.handler("greeting", "local.say_hello")({}, None) == {"greetings": ["Hi!"]}
    assert second.handler("greeting", "local.say_hello")({}, None) == {"greetings": ["Hey"]}
    assert expand_env(["${A:}", "${B:https://example.org/v1}"], {}) == ["", "https://example.org/v1"]
    with pytest.raises(ValueError, match="Missing environment variable"):
        expand_env("${MANDATORY}", {})


def test_initial_state_and_strict_schema(catalog):
    _, raw, _ = catalog
    wf = WorkflowDef.model_validate(raw)
    values = wf.initial_state({"name": "Ada"})
    assert values == {"name": "Ada", "greetings": []}
    values["greetings"].append("Hi!")
    assert wf.defaults()["greetings"] == []
    with pytest.raises(ValueError, match="required"):
        wf.initial_state({})
    with pytest.raises(ValueError, match="unknown inputs"):
        wf.initial_state({"unknown": True})
    with pytest.raises(ValueError, match="expects a str"):
        wf.validate_patch({"name": False})
    with pytest.raises(ValueError, match="Extra inputs"):
        WorkflowDef.model_validate({**raw, "nods": []})


def test_invalid_references_and_duplicate_yaml(catalog):
    root, raw, private = catalog
    raw["nodes"][0]["handler"] = "local.unknown"
    save_workflow(root, raw)
    with pytest.raises(ValueError, match="unknown handler"):
        Registry.load(root)
    with (private.parent / "workflow.yaml").open("a", encoding="utf-8") as file:
        file.write("name: second\n")
    with pytest.raises(ValueError, match="Duplicate YAML key"):
        Registry.load(root)


def test_subgraph_cycle_reports_dependency_path(catalog):
    root, raw, _ = catalog
    for parent, child in [("greeting", "wrapper"), ("wrapper", "greeting")]:
        wf = {**raw, "id": parent, "nodes": [{
            "type": "subgraph", "id": "say_hello", "workflow_ref": child, "input_mapping": {"name": "name"},
        }]}
        save_workflow(root, wf)
    with pytest.raises(ValueError, match="greeting -> wrapper -> greeting"):
        Registry.load(root)
