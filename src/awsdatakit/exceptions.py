"""Exception hierarchy. Everything raised by awsdatakit derives from DataKitError."""


class DataKitError(Exception):
    """Base class for all awsdatakit errors."""


class ConfigError(DataKitError):
    """Configuration is missing, malformed, or incomplete for the requested operation."""


class EnvironmentMismatchError(DataKitError):
    """Credentials point at a different AWS account than the environment expects."""


class ObjectExistsError(DataKitError):
    """A write was refused because the target S3 key already exists."""


class InvalidKeyError(DataKitError):
    """An S3 key or partition value is unsafe (path traversal, empty, bad characters)."""


class SchemaMismatchError(DataKitError):
    """Actual schema differs from the expected schema."""

    def __init__(self, message: str, diff: "object | None" = None) -> None:
        super().__init__(message)
        self.diff = diff


class QueryFailedError(DataKitError):
    """An Athena or Redshift statement ended in FAILED or CANCELLED."""


class QueryTimeoutError(DataKitError):
    """A statement did not finish within the allowed time."""
