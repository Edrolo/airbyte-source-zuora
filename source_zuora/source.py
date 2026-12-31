#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import logging
from datetime import datetime
from functools import cached_property
from typing import Any, Iterable, Iterator, List, Mapping, MutableMapping, Optional, Tuple

import pendulum
from airbyte_cdk.models import (
    AirbyteCatalog,
    AirbyteMessage,
    AirbyteStateMessage,
    AirbyteStream,
    ConfiguredAirbyteCatalog,
    SyncMode,
)
from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.streams import CheckpointMixin, Stream
from airbyte_cdk.utils import AirbyteTracedException

from .zuora_auth import ZuoraAuthenticator
from .zuora_backend import DATA_QUERY, QueryBackend, get_backend
from .zuora_errors import (
    QueryWindowError,
    ZOQLQueryCannotProcessObject,
    ZOQLQueryFailed,
    ZuoraConfigError,
)
from .zuora_excluded_streams import ZUORA_EXCLUDED_STREAMS

logger = logging.getLogger("airbyte")

CURSOR_FIELD = "updateddate"
ALT_CURSOR_FIELD = "createddate"


def requested_objects(config: Mapping[str, Any]) -> List[str]:
    """Names from `objects_to_discover`, lowercased, without blanks or duplicates."""
    names = (name.strip().lower() for name in config.get("objects_to_discover") or [])
    return list(dict.fromkeys(name for name in names if name))


def select_objects(available: List[str], config: Mapping[str, Any]) -> List[str]:
    """
    The objects to offer as streams: everything Zuora returned minus the excluded
    ones, narrowed to `objects_to_discover` when that is set. A requested name that
    cannot be provided is an error, so a typo never quietly loses a stream.
    """
    selectable = [name for name in available if name not in ZUORA_EXCLUDED_STREAMS]
    requested = requested_objects(config)
    if not requested:
        return selectable

    excluded = [name for name in requested if name in ZUORA_EXCLUDED_STREAMS]
    known = {name.lower() for name in selectable}
    unknown = [name for name in requested if name not in known and name not in excluded]
    problems = []
    if unknown:
        problems.append(
            f"not returned by Zuora's {config.get('query_api') or DATA_QUERY} API "
            f"(object names differ between Data Query and AQuA): {', '.join(unknown)}"
        )
    if excluded:
        problems.append(f"objects this connector never syncs: {', '.join(excluded)}")
    if problems:
        raise ZuoraConfigError(
            f"`Objects to Discover` has names that cannot be used - {'; '.join(problems)}. "
            f"Correct or remove them."
        )
    return [name for name in selectable if name.lower() in requested]


def usable_catalog_schema(stream: AirbyteStream) -> Optional[Mapping[str, Any]]:
    """
    The configured catalog's schema, if the cursor can safely be resolved from it.

    Airbyte removes deselected fields from this schema but leaves `default_cursor_field`
    as discovery set it. So a missing `updateddate` may only mean it was deselected, and
    trusting the schema would silently change the cursor or drop to a full refresh.
    """
    properties = (stream.json_schema or {}).get("properties") or {}
    if CURSOR_FIELD in properties:
        return stream.json_schema
    if ALT_CURSOR_FIELD in properties and stream.default_cursor_field == [ALT_CURSOR_FIELD]:
        return stream.json_schema
    return None


class ZuoraObjectStream(Stream, CheckpointMixin):
    """
    One dynamically-discovered Zuora object. Emits per-stream incremental state
    keyed on the resolved cursor field.

    Uses ``CheckpointMixin`` (the ``state`` getter/setter contract) rather than the
    deprecated ``IncrementalMixin``; whether the stream syncs incrementally is decided
    by the CDK from ``cursor_field`` (empty list -> full-refresh only), not the mixin.
    """

    primary_key = "id"

    def __init__(
        self,
        name: str,
        client: QueryBackend,
        config: Mapping[str, Any],
        catalog_schema: Optional[Mapping[str, Any]] = None,
        confirm_exists_before_skip: bool = False,
    ):
        self._name = name
        self._client = client
        self._config = config
        self._catalog_schema = catalog_schema
        self._confirm_exists_before_skip = confirm_exists_before_skip
        self._cursor_value: Optional[str] = None

    @property
    def name(self) -> str:
        return self._name

    @cached_property
    def cursor_field(self):
        properties = self.get_json_schema()["properties"]
        if CURSOR_FIELD in properties:
            return CURSOR_FIELD
        if ALT_CURSOR_FIELD in properties:
            return ALT_CURSOR_FIELD
        return []

    @property
    def state(self) -> Mapping[str, Any]:
        if self._cursor_value and self.cursor_field:
            return {self.cursor_field: self._cursor_value}
        return {}

    @state.setter
    def state(self, value: Mapping[str, Any]) -> None:
        self._cursor_value = value.get(CURSOR_FIELD) or value.get(ALT_CURSOR_FIELD)

    @property
    def state_checkpoint_interval(self) -> Optional[int]:
        return None  # records within a slice are not guaranteed globally ordered

    @property
    def window_in_days(self) -> float:
        value = self._config.get("window_in_days", "90")
        try:
            return float(value)
        except (TypeError, ValueError):
            raise QueryWindowError(value)

    def get_json_schema(self) -> Mapping[str, Any]:
        if self._catalog_schema is not None:
            return self._catalog_schema
        return {"type": "object", "properties": dict(self._client.describe_object(self.name))}

    def stream_slices(
        self, *, sync_mode=SyncMode.full_refresh, cursor_field=None, stream_state=None
    ) -> Iterable[Optional[Mapping[str, Any]]]:
        if not self.cursor_field:
            yield None
            return

        local_tz = pendulum.local_timezone()
        start_date = pendulum.parse(self._config["start_date"]).in_timezone(local_tz)
        end_date = pendulum.now(local_tz)

        cursor_state = self.state.get(self.cursor_field) if self.cursor_field else None
        if cursor_state:
            start_date = pendulum.parse(cursor_state)

        start_date = min(start_date, end_date)
        while start_date <= end_date:
            end_slice = start_date.add(days=self.window_in_days)
            yield {"start_date": start_date, "end_date": end_slice}
            start_date = end_slice

    def read_records(
        self,
        sync_mode: SyncMode,
        cursor_field: Optional[List[str]] = None,
        stream_slice: Optional[Mapping[str, Any]] = None,
        stream_state: Optional[Mapping[str, Any]] = None,
    ) -> Iterable[Mapping[str, Any]]:
        cursor = self.cursor_field or None
        try:
            if cursor and stream_slice:
                records = self._client.read_object(
                    self.name,
                    cursor=cursor,
                    start=stream_slice.get("start_date"),
                    end=stream_slice.get("end_date"),
                )
            else:
                records = self._client.read_object(self.name)
            for record in records:
                if cursor:
                    incoming = record.get(cursor)
                    if incoming:
                        self._cursor_value = max(self._cursor_value or "", incoming)
                yield record
        except ZOQLQueryCannotProcessObject as error:
            if self._confirm_exists_before_skip:
                # Read did not list the tables, so make sure this is an object we may
                # not read rather than one that has gone, which must not pass as a skip.
                if self.name not in self._client.list_objects():
                    raise
                self._confirm_exists_before_skip = False
            logger.warning("Skipping stream '%s': %s", self.name, error.message)
            return
        except ZOQLQueryFailed as error:
            if "cannot be resolved" not in (error.message or ""):
                raise
            # schema advertised a cursor the query engine rejected — fetch full object
            yield from self._client.read_object(self.name)


class SourceZuora(AbstractSource):
    # Set only while `read` runs; the CDK builds its streams through `streams(config)`,
    # which is not given the catalog.
    _catalog_being_read: Optional[ConfiguredAirbyteCatalog] = None

    def check_connection(
        self, logger: logging.Logger, config: Mapping[str, Any]
    ) -> Tuple[bool, Optional[Any]]:
        auth = ZuoraAuthenticator(config)
        if not auth.url_base:
            return False, (
                f"Unknown tenant_endpoint {config.get('tenant_endpoint')!r}. "
                f"Choose a valid endpoint from the connector spec."
            )
        try:
            client = get_backend(config, auth.get_auth(), auth.url_base)
            objects = client.list_objects()
        except AirbyteTracedException as error:
            return False, error.message
        except Exception as error:
            return False, f"Unable to connect to Zuora: {error}"
        if not objects:
            return False, (
                "Connected to Zuora but no queryable objects were returned. Confirm the "
                "Data Query feature is enabled and the API user has query permissions."
            )
        try:
            select_objects(objects, config)
        except ZuoraConfigError as error:
            return False, error.message
        return True, None

    def discover(self, logger: logging.Logger, config: Mapping[str, Any]) -> AirbyteCatalog:
        # Pre-fetch every stream's schema concurrently so the per-stream
        # get_json_schema() calls below hit the client cache. One sequential DESCRIBE
        # job per object otherwise blows past Airbyte's discover timeout on large tenants.
        streams = self.streams(config)
        if streams:
            streams[0]._client.warm_describe_cache([stream.name for stream in streams])
        # An object with no queryable fields (AQuA: none carrying the `export`
        # context) cannot be selected from, so it is not advertised as a stream.
        queryable = [s for s in streams if s.get_json_schema().get("properties")]
        if requested_objects(config) and len(queryable) < len(streams):
            hollow = ", ".join(s.name for s in streams if s not in queryable)
            raise ZuoraConfigError(
                f"`Objects to Discover` names objects with no queryable fields: {hollow}. "
                f"Remove them."
            )
        return AirbyteCatalog(streams=[stream.as_airbyte_stream() for stream in queryable])

    def read(
        self,
        logger: logging.Logger,
        config: Mapping[str, Any],
        catalog: ConfiguredAirbyteCatalog,
        state: Optional[List[AirbyteStateMessage]] = None,
    ) -> Iterator[AirbyteMessage]:
        self._catalog_being_read = catalog
        try:
            yield from super().read(logger, config, catalog, state)
        finally:
            self._catalog_being_read = None

    def streams(self, config: Mapping[str, Any]) -> List[Stream]:
        auth = ZuoraAuthenticator(config)
        client = get_backend(config, auth.get_auth(), auth.url_base)
        if self._catalog_being_read is not None:
            return self._streams_to_read(client, config, self._catalog_being_read)
        return [
            ZuoraObjectStream(name, client, config)
            for name in select_objects(client.list_objects(), config)
        ]

    @staticmethod
    def _streams_to_read(
        client: QueryBackend, config: Mapping[str, Any], catalog: ConfiguredAirbyteCatalog
    ) -> List[Stream]:
        """
        Streams for a sync. The catalog says what to sync, so `objects_to_discover` is
        not applied: a stream still selected in the connection keeps syncing.
        """
        if client.reads_need_live_describe:
            return [
                ZuoraObjectStream(name, client, config)
                for name in client.list_objects()
                if name not in ZUORA_EXCLUDED_STREAMS
            ]
        # No SHOW TABLES, and a DESCRIBE only where the catalog's schema can't be used.
        return [
            ZuoraObjectStream(
                configured.stream.name,
                client,
                config,
                catalog_schema=usable_catalog_schema(configured.stream),
                confirm_exists_before_skip=True,
            )
            for configured in catalog.streams
            if configured.stream.name not in ZUORA_EXCLUDED_STREAMS
        ]
