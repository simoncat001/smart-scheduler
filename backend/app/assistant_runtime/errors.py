class AssistantConfigurationError(RuntimeError):
    """The host has not configured a usable model or store."""


class AssistantGatewayError(RuntimeError):
    """The model gateway could not complete the request."""


class AssistantOutputError(ValueError):
    """The model did not produce an acceptable result."""


class StoreNotFoundError(LookupError):
    """The requested record is not visible in this scope."""


class StoreConflictError(RuntimeError):
    """Another writer already owns this turn."""
