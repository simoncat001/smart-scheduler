"""Public API for the portable Smart Scheduler assistant."""
from .runtime.errors import AssistantConfigurationError, AssistantGatewayError, AssistantOutputError
from .runtime.errors import StoreConflictError, StoreNotFoundError
from .runtime.host_memory import HostMemoryRequest
from .runtime.host_tools import bind_mcp_read_tools, bind_skill_read_tools, compose_tool_registries
from .runtime.model import AssistantModel, ModelSettings
from .runtime.runtime import AssistantRuntime
from .runtime.storage import AssistantStore
from .runtime.tooling import ReadTool, ReadToolCatalog, verify_tool_receipt
from .vendor.hermes_core import Agent, AgentConfig, ToolRegistry, ToolSpec

__all__ = [
    "Agent", "AgentConfig", "AssistantConfigurationError", "AssistantGatewayError",
    "AssistantModel", "AssistantOutputError", "AssistantRuntime", "AssistantStore",
    "HostMemoryRequest", "ModelSettings", "ReadTool", "ReadToolCatalog", "StoreConflictError", "StoreNotFoundError",
    "ToolRegistry", "ToolSpec", "verify_tool_receipt",
    "bind_mcp_read_tools", "bind_skill_read_tools", "compose_tool_registries",
]
