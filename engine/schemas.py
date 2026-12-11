"""Validated models shared by the registry, compiler and HTTP service."""

from copy import deepcopy
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator


Identifier = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z][a-zA-Z0-9_-]*$")]
OutputFormat = Literal["text", "json"]
RunSource = Literal["web", "mcp", "api"]
STATE_TYPES = {"str": str, "int": int, "float": float, "bool": bool, "list": list, "dict": dict}


class Schema(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)


class ModelDef(Schema):
    provider: Literal["openai_compatible", "mock"]
    model: str = Field(min_length=1)
    base_url: str | None = None
    api_key: str = Field(default="", repr=False, exclude=True)
    temperature: float = 0.2


class DatasourceDef(Schema):
    type: str
    url: str = Field(min_length=1, repr=False)
    read_only: bool = True
    description: str = ""


class AgentDef(Schema):
    id: Identifier
    name: str
    model: str = "default"
    system_prompt: str
    tools: list[str] = Field(default_factory=list)
    output_format: OutputFormat = "text"


class FieldDef(Schema):
    name: str
    label: str
    type: Literal["text", "textarea", "select", "number", "checkbox", "json"] = "text"
    required: bool = False
    default: Any = None
    options: list[Any] = Field(default_factory=list)
    placeholder: str = ""

    @model_validator(mode="after")
    def check_options(self):
        if self.type == "select" and not self.options:
            raise ValueError(f"{self.name} needs at least one option")
        if self.options and self.default is not None and self.default not in self.options:
            raise ValueError(f"{self.name} default must be an available option")
        return self


class StateFieldDef(Schema):
    type: Literal["str", "int", "float", "bool", "list", "dict", "any"]
    default: Any = None
    reducer: Literal["replace", "append"] = "replace"

    def check_value(self, name: str, value: Any) -> None:
        expected = STATE_TYPES.get(self.type)
        if expected is None or type(value) is expected:
            return
        if self.type == "float" and type(value) is int:
            return
        raise ValueError(f"{name} expects a {self.type} value")

    @model_validator(mode="after")
    def check_default(self):
        if "default" not in self.model_fields_set and self.type != "any":
            self.default = STATE_TYPES[self.type]()
        self.check_value("default", self.default)
        if self.reducer == "append" and self.type != "list":
            raise ValueError("append reducer requires a list state field")
        return self


class HitlDef(Schema):
    mode: Literal["before", "after"]
    title: str
    description: str = ""
    editable_fields: list[str] = Field(default_factory=list)


class RetryDef(Schema):
    max_attempts: int = Field(default=1, ge=1)
    backoff_s: float = Field(default=1.0, ge=0, allow_inf_nan=False)


class NodeDef(Schema):
    id: Identifier
    type: Literal["agent", "python", "subgraph", "pi"]
    name: str = ""
    hitl: HitlDef | None = None
    agent_ref: str | None = None
    model: str | None = None
    system_prompt: str | None = None
    tools: list[str] | None = None
    input_template: str | None = None
    output_key: str | None = None
    output_format: OutputFormat | None = None
    handler: str | None = None
    workflow_ref: str | None = None
    input_mapping: dict[str, str] = Field(default_factory=dict)
    output_mapping: dict[str, str] = Field(default_factory=dict)
    retry: RetryDef | None = None
    workspace: str = "."
    timeout_s: int = Field(default=180, ge=1)
    extra_args: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def check_node(self):
        fields = {
            "python": {"handler", "retry"},
            "subgraph": {"workflow_ref", "input_mapping", "output_mapping"},
            "agent": {"agent_ref", "model", "system_prompt", "tools", "input_template", "output_key", "output_format", "retry"},
            "pi": {"workspace", "input_template", "timeout_s", "extra_args", "output_key", "retry"},
        }
        unknown = self.model_fields_set - {"id", "type", "name", "hitl"} - fields[self.type]
        if unknown:
            raise ValueError(f"{self.id}: invalid {self.type} node fields {sorted(unknown)}")
        required = {"python": ["handler"], "subgraph": ["workflow_ref"],
                    "agent": ["input_template", "output_key"], "pi": ["input_template", "output_key"]}
        if any(not getattr(self, field) for field in required[self.type]):
            raise ValueError(f"{self.id}: {self.type} node needs {', '.join(required[self.type])}")
        return self


class RouteDef(Schema):
    when: str | None = None
    condition_ref: str | None = None
    to: str | None = None
    default: str | None = None
    max_loops: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def check_route(self):
        if self.default and not any((self.to, self.when, self.condition_ref, self.max_loops)):
            return self
        if self.to and not self.default and bool(self.when) != bool(self.condition_ref):
            return self
        raise ValueError("Route requires either a default destination or a condition and destination")


class EdgeDef(Schema):
    source: str = Field(alias="from")
    type: Literal["direct", "conditional"] = "direct"
    to: str | None = None
    routes: list[RouteDef] = Field(default_factory=list)
    condition_ref: str | None = None
    max_loops: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def check_edge(self):
        if self.type == "direct":
            if not self.to or self.routes or self.condition_ref:
                raise ValueError("Direct edge requires a single destination")
        elif self.to or bool(self.routes) == bool(self.condition_ref):
            raise ValueError("Conditional edge requires routes or a condition_ref")
        elif self.routes and (not self.routes[-1].default or any(r.default for r in self.routes[:-1])):
            raise ValueError("Conditional routes must end with one default destination")
        return self


class WorkflowDef(Schema):
    id: Identifier
    name: str
    description: str = ""
    version: str = "1.0.0"
    output_field: str = "final_report"
    input_fields: list[FieldDef]
    state: dict[str, StateFieldDef]
    nodes: list[NodeDef] = Field(min_length=1)
    entry_point: str
    edges: list[EdgeDef]

    def defaults(self) -> dict:
        return {key: deepcopy(field.default) for key, field in self.state.items()}

    def validate_patch(self, patch: dict) -> dict:
        for key, value in patch.items():
            if key not in self.state:
                raise ValueError(f"{self.id}: unknown state field {key!r}")
            self.state[key].check_value(key, value)
        return patch

    def initial_state(self, inputs: dict) -> dict:
        names = {field.name for field in self.input_fields}
        if extra := inputs.keys() - names:
            raise ValueError(f"{self.id}: unknown inputs {sorted(extra)}")
        state = self.defaults()
        for field in self.input_fields:
            value = inputs.get(field.name, field.default)
            if field.required and (value is None or isinstance(value, str) and not value.strip()):
                raise ValueError(f"{field.name} is required")
            if field.name not in inputs and value is None:
                continue
            if field.options and value not in field.options:
                raise ValueError(f"{field.name} must be an available option")
            state[field.name] = deepcopy(value)
        return self.validate_patch(state)

    @model_validator(mode="after")
    def check_graph(self):
        nodes = {node.id for node in self.nodes}
        if len(nodes) != len(self.nodes) or self.entry_point not in nodes:
            raise ValueError(f"{self.id}: node IDs must be unique and include entry_point")
        names = [field.name for field in self.input_fields]
        if len(set(names)) != len(names):
            raise ValueError(f"{self.id}: duplicate input field names")
        state_refs = set(names)
        for field in self.input_fields:
            if field.default is not None:
                self.validate_patch({field.name: field.default})
            for option in field.options:
                self.validate_patch({field.name: option})
        for node in self.nodes:
            if node.output_key:
                state_refs.add(node.output_key)
            if node.hitl:
                state_refs.update(node.hitl.editable_fields)
            state_refs.update(node.input_mapping)
            state_refs.update(node.output_mapping.values())
        if missing := state_refs - self.state.keys():
            raise ValueError(f"{self.id}: unknown state fields {sorted(missing)}")
        for edge in self.edges:
            destinations = [edge.to] if edge.to else [route.to or route.default for route in edge.routes]
            if edge.source not in nodes or set(destinations) - nodes - {"__end__"}:
                raise ValueError(f"{self.id}: edge references unknown node at {edge.source} -> {destinations}")
        return self


class RunCreate(Schema):
    workflow_id: str
    inputs: dict[str, Any] = Field(default_factory=dict)
    session_id: str | None = None
    source: RunSource | None = None


class SessionCreate(Schema):
    workflow_id: str
    title: str | None = None
    source: RunSource = "api"


class ResumeRequest(Schema):
    action: Literal["approve", "edit", "reject"]
    edits: dict[str, Any] = Field(default_factory=dict)
    comment: str | None = None


class ReplayRequest(Schema):
    checkpoint_id: str
    state_overrides: dict[str, Any] = Field(default_factory=dict)
