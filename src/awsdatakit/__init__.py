"""awsdatakit: environment-aware AWS data engineering utilities."""

from .config import EnvConfig, get_env_config, load_config_file, register_config
from .exceptions import (
    ConfigError,
    DataKitError,
    EnvironmentMismatchError,
    InvalidKeyError,
    ObjectExistsError,
    QueryFailedError,
    QueryTimeoutError,
    SchemaMismatchError,
)
from .s3 import get_dataframe, get_json, list_keys, put_dataframe_partitioned, safe_put_object
from .schema import assert_schema_matches, compare_schemas, schema_from_dataframe
from .session import get_client, get_session

__version__ = "0.1.0"
__all__ = [
    "ConfigError", "DataKitError", "EnvConfig", "EnvironmentMismatchError", "InvalidKeyError",
    "ObjectExistsError", "QueryFailedError", "QueryTimeoutError", "SchemaMismatchError",
    "assert_schema_matches", "compare_schemas", "get_client", "get_dataframe", "get_env_config",
    "get_json", "get_session", "list_keys", "load_config_file", "put_dataframe_partitioned",
    "register_config", "safe_put_object", "schema_from_dataframe",
]
