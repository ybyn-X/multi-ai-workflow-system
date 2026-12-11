"""Discover one generation of trusted, repository-owned workflow assets."""

import inspect
import sys
from collections.abc import Callable
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
from types import ModuleType
from typing import TypeVar

import yaml
from pydantic import ValidationError

from .env import environment, expand_env
from .schemas import AgentDef, DatasourceDef, ModelDef, WorkflowDef


Function = TypeVar("Function", bound=Callable)


def _register(kind: str, name: str):
    def mark(function: Function) -> Function:
        setattr(function, "__workflow_asset__", (kind, name))
        return function

    return mark


def register_tool(name: str):
    return _register("tool", name)


def register_node(name: str):
    return _register("node", name)


class _UniqueKeyLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        result = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if not isinstance(key, str):
                raise ValueError(f"YAML keys must be strings at line {key_node.start_mark.line + 1}")
            if key in result:
                raise ValueError(f"Duplicate YAML key {key!r} at line {key_node.start_mark.line + 1}")
            result[key] = self.construct_object(value_node, deep=deep)
        return result


def _yaml(path: Path) -> tuple[str, dict]:
    source = path.read_text(encoding="utf-8-sig")
    try:
        data = yaml.load(source, Loader=_UniqueKeyLoader)
        if not isinstance(data, dict):
            raise ValueError("Expected a YAML mapping")
    except (ValueError, yaml.YAMLError) as exc:
        raise ValueError(f"{path}: {exc}") from exc
    return source, data


class _FreshSourceLoader(SourceFileLoader):
    def get_code(self, fullname):
        # Reloads within one filesystem timestamp tick must see new source.
        return self.source_to_code(self.get_data(self.path), self.path)


def _load_module(path: Path, root: Path) -> ModuleType:
    name = ".".join(path.relative_to(root).with_suffix("").parts)
    loader = _FreshSourceLoader(name, str(path))
    module = module_from_spec(spec_from_loader(name, loader))
    previous = sys.modules.get(name)
    sys.modules[name] = module
    try:
        loader.exec_module(module)
    except Exception:
        if previous is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = previous
        raise
    return module


def _functions(module: ModuleType):
    for name, function in inspect.getmembers(module, inspect.isfunction):
        if function.__module__ == module.__name__ and not name.startswith("_"):
            yield name, function


class Registry:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.workflows: dict[str, WorkflowDef] = {}
        self.sources: dict[str, str] = {}
        self.models: dict[str, ModelDef] = {}
        self.datasources: dict[str, DatasourceDef] = {}
        self.agents: dict[str, AgentDef] = {}
        self.tools: dict[str, Callable] = {}
        self.shared_nodes: dict[str, Callable] = {}
        self._local: dict[str, dict[str, Callable]] = {}

    @classmethod
    def load(cls, root: Path | str) -> "Registry":
        registry = cls(Path(root))
        registry._load_configs()
        registry._load_assets()
        registry._validate_references()
        return registry

    def _load_configs(self):
        variables = environment(self.root)
        for name, target, schema in (
            ("models", self.models, ModelDef), ("datasources", self.datasources, DatasourceDef)
        ):
            path = self.root / "config" / f"{name}.yaml"
            _, data = _yaml(path)
            if data.keys() != {name} or not isinstance(data[name], dict):
                raise ValueError(f"{path}: expected a {name} mapping")
            for key, values in data[name].items():
                try:
                    target[key] = schema.model_validate(expand_env(values, variables))
                except ValueError as exc:
                    raise ValueError(f"{path} [{key}]: {exc}") from exc

    def _load_assets(self):
        for group in ("tools", "nodes"):
            for path in sorted((self.root / "shared" / group).rglob("*.py")):
                if path.name.startswith("_"):
                    continue
                module = _load_module(path, self.root)
                for _, function in _functions(module):
                    marker = getattr(function, "__workflow_asset__", None)
                    if marker is None:
                        continue
                    kind, name = marker
                    target = self.tools if kind == "tool" else self.shared_nodes
                    if name in target:
                        raise ValueError(f"{path}: duplicate {kind} {name!r}")
                    target[name] = function

        for path in sorted((self.root / "shared" / "agents").glob("*.yaml")):
            _, data = _yaml(path)
            try:
                agent = AgentDef.model_validate(data)
            except ValidationError as exc:
                raise ValueError(f"{path}: {exc}") from exc
            if agent.id in self.agents:
                raise ValueError(f"{path}: duplicate agent {agent.id!r}")
            self.agents[agent.id] = agent

        for path in sorted((self.root / "workflows").glob("*/workflow.yaml")):
            source, data = _yaml(path)
            try:
                workflow = WorkflowDef.model_validate(data)
            except ValidationError as exc:
                raise ValueError(f"{path}: {exc}") from exc
            if workflow.id != path.parent.name:
                raise ValueError(f"{path}: workflow ID must match directory name")
            self.workflows[workflow.id] = workflow
            self.sources[workflow.id] = source
            local_path = path.with_name("nodes.py")
            if local_path.is_file():
                self._local[workflow.id] = dict(_functions(_load_module(local_path, self.root)))

    def handler(self, workflow_id: str, ref: str) -> Callable:
        if ref.startswith("local."):
            function = self._local.get(workflow_id, {}).get(ref.removeprefix("local."))
        else:
            function = self.shared_nodes.get(ref)
        if function is None:
            raise ValueError(f"{workflow_id}: unknown handler {ref!r}")
        return function

    def _agent_assets(self, location: str, model: str, tools: list[str]):
        if model not in self.models:
            raise ValueError(f"{location}: unknown model {model!r}")
        if unknown := set(tools) - self.tools.keys():
            raise ValueError(f"{location}: unknown tools {sorted(unknown)}")

    def _validate_references(self):
        dependencies: dict[str, list[str]] = {}
        for agent in self.agents.values():
            self._agent_assets(agent.id, agent.model, agent.tools)
        for workflow in self.workflows.values():
            deps = dependencies[workflow.id] = []
            for node in workflow.nodes:
                where = f"{workflow.id}.{node.id}"
                if node.type == "python":
                    self.handler(workflow.id, node.handler)
                elif node.type == "agent":
                    template = self.agents.get(node.agent_ref)
                    if node.agent_ref and template is None:
                        raise ValueError(f"{where}: unknown agent {node.agent_ref!r}")
                    model = node.model or (template.model if template else "default")
                    tools = node.tools if node.tools is not None else (template.tools if template else [])
                    self._agent_assets(where, model, tools)
                elif node.type == "subgraph":
                    child = self.workflows.get(node.workflow_ref)
                    if child is None:
                        raise ValueError(f"{where}: unknown workflow {node.workflow_ref!r}")
                    inputs = {field.name for field in child.input_fields}
                    if missing := set(node.input_mapping.values()) - inputs:
                        raise ValueError(f"{where}: unknown child input fields {sorted(missing)}")
                    if missing := node.output_mapping.keys() - child.state.keys():
                        raise ValueError(f"{where}: unknown child output fields {sorted(missing)}")
                    deps.append(child.id)
            for edge in workflow.edges:
                for ref in [edge.condition_ref, *(route.condition_ref for route in edge.routes)]:
                    if ref:
                        self.handler(workflow.id, ref)
        visited: set[str] = set()

        def visit(workflow_id: str, path: tuple[str, ...]):
            if workflow_id in path:
                raise ValueError("Subgraph dependency cycle: " + " -> ".join((*path, workflow_id)))
            if workflow_id not in visited:
                for child_id in dependencies[workflow_id]:
                    visit(child_id, (*path, workflow_id))
                visited.add(workflow_id)

        for workflow_id in dependencies:
            visit(workflow_id, ())

    def inventory(self) -> dict[str, list[str]]:
        return {
            "models": sorted(self.models), "datasources": sorted(self.datasources),
            "tools": sorted(self.tools), "agents": sorted(self.agents), "shared_nodes": sorted(self.shared_nodes),
        }
