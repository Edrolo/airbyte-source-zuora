"""
How many table lookups each command makes, counted at the HTTP layer through the real
clients and the real CDK read loop, plus the behaviour that must survive making fewer.
"""

import json
import logging
import re

import pytest
from airbyte_cdk.models import (
    AirbyteStateMessage,
    AirbyteStateType,
    AirbyteStreamState,
    ConfiguredAirbyteCatalogSerializer,
    StreamDescriptor,
    Type,
)
from airbyte_cdk.models.airbyte_protocol import AirbyteStateBlob
from airbyte_cdk.utils import AirbyteTracedException

from source_zuora.source import SourceZuora

LOGGER = logging.getLogger("airbyte")
BASE = "https://rest.zuora.com"
S3 = "https://s3.amazonaws.com"

CONFIG = {
    "start_date": "2026-01-01",
    "window_in_days": "36500",  # one slice per stream, so one SELECT per stream
    "data_query": "Live",
    "tenant_endpoint": "US Production",
    "client_id": "cid",
    "client_secret": "secret",
}

STRING = {"type": ["string", "null"]}
BOTH_CURSORS = ("id", "createddate", "updateddate")

PRODUCTION_STREAMS = [
    "account", "creditmemo", "invoice", "invoicehistory", "invoiceitem",
    "invoiceitemadjustment", "invoicepayment", "orderlineitem", "orders", "payment",
    "paymentapplication", "paymentmethod", "product", "productrateplan",
    "productrateplancharge", "productrateplanchargetier", "refund", "refundapplication",
    "subscription",
]  # fmt: skip


class DataQueryTenant:
    """A Zuora tenant behind the Data Query API. `queries` records every job submitted."""

    def __init__(self, requests_mock, tables, rows=None, errors=None):
        self.tables = tables
        self.rows = rows or {}
        self.errors = errors or {}  # query prefix -> job error message
        self.queries = []
        requests_mock.post(f"{BASE}/oauth/token", json={"access_token": "t", "expires_in": 3600})
        requests_mock.post(f"{BASE}/query/jobs", json=self._submit)
        requests_mock.get(re.compile(f"{BASE}/query/jobs/"), json=self._poll)
        requests_mock.get(re.compile(S3), text=self._download)

    @property
    def lookups(self):
        return [q for q in self.queries if q.startswith(("SHOW", "DESCRIBE"))]

    @property
    def selects(self):
        return [q for q in self.queries if q.startswith("select")]

    def _submit(self, request, _context):
        self.queries.append(request.json()["query"])
        return {"data": {"id": str(len(self.queries) - 1)}}

    def _query_for(self, request):
        return self.queries[int(request.path.rsplit("/", 1)[1])]

    def _poll(self, request, _context):
        query = self._query_for(request)
        for prefix, message in self.errors.items():
            if query.startswith(prefix):
                return {"data": {"queryStatus": "failed", "errorMessage": message}}
        job = request.path.rsplit("/", 1)[1]
        return {"data": {"queryStatus": "completed", "dataFile": f"{S3}/{job}"}}

    def _download(self, request, _context):
        query = self._query_for(request)
        if query == "SHOW TABLES":
            rows = [{"Table": name} for name in self.tables]
        elif query.startswith("DESCRIBE "):
            rows = [{"Column": c, "Type": "varchar"} for c in self.tables[query.split()[1]]]
        else:
            rows = self.rows.get(query.split()[3], [])
        return "\n".join(json.dumps(row) for row in rows)


def configured(name, columns=BOTH_CURSORS, default_cursor=("updateddate",), incremental=True):
    return {
        "stream": {
            "name": name,
            "json_schema": {"type": "object", "properties": {c: STRING for c in columns}}
            if columns
            else {},
            "supported_sync_modes": ["full_refresh", "incremental"],
            "source_defined_cursor": True,
            "default_cursor_field": list(default_cursor),
            "source_defined_primary_key": [["id"]],
        },
        "sync_mode": "incremental" if incremental else "full_refresh",
        "cursor_field": list(default_cursor),
        "destination_sync_mode": "append",
    }


def read(streams, config=CONFIG, state=None):
    catalog = ConfiguredAirbyteCatalogSerializer.load({"streams": streams})
    return list(SourceZuora().read(LOGGER, config, catalog, state or []))


def records(messages):
    return [m.record.data for m in messages if m.type == Type.RECORD]


def last_state(messages):
    return [m.state for m in messages if m.type == Type.STATE][-1].stream.stream_state.__dict__


def statuses(messages, name):
    return [
        m.trace.stream_status.status.value
        for m in messages
        if m.type == Type.TRACE
        and m.trace.stream_status
        and m.trace.stream_status.stream_descriptor.name == name
    ]


# --- discover and check with a table list ---


def test_discover_without_a_list_describes_every_table(requests_mock):
    tenant = DataQueryTenant(requests_mock, {f"t{i}": BOTH_CURSORS for i in range(30)})
    catalog = SourceZuora().discover(LOGGER, CONFIG)
    assert len(catalog.streams) == 30
    assert len(tenant.lookups) == 31  # SHOW TABLES + one DESCRIBE each


@pytest.mark.parametrize("value", [None, [], [""], ["  "]])
def test_discover_treats_an_empty_list_as_no_list(requests_mock, value):
    DataQueryTenant(requests_mock, {"account": BOTH_CURSORS, "invoice": BOTH_CURSORS})
    catalog = SourceZuora().discover(LOGGER, {**CONFIG, "objects_to_discover": value})
    assert [s.name for s in catalog.streams] == ["account", "invoice"]


def test_discover_with_a_list_describes_only_those_tables(requests_mock):
    tables = {name: BOTH_CURSORS for name in PRODUCTION_STREAMS}
    tables.update({f"unused{i}": BOTH_CURSORS for i in range(171)})
    # An unused object that cannot be described must no longer fail discovery.
    tenant = DataQueryTenant(requests_mock, tables, errors={"DESCRIBE unused7": "broken"})
    catalog = SourceZuora().discover(
        LOGGER, {**CONFIG, "objects_to_discover": PRODUCTION_STREAMS}
    )
    assert [s.name for s in catalog.streams] == PRODUCTION_STREAMS
    assert sorted(tenant.lookups) == sorted(
        ["SHOW TABLES"] + [f"DESCRIBE {name}" for name in PRODUCTION_STREAMS]
    )


def test_list_ignores_case_whitespace_blanks_and_duplicates(requests_mock):
    DataQueryTenant(requests_mock, {"account": BOTH_CURSORS, "invoice": BOTH_CURSORS})
    config = {**CONFIG, "objects_to_discover": [" Account ", "account", "", "ACCOUNT"]}
    assert [s.name for s in SourceZuora().discover(LOGGER, config).streams] == ["account"]


BAD_NAMES = [("accuont", "not returned by Zuora"), ("Archived_Usage", "never syncs")]


@pytest.mark.parametrize("name, reason", BAD_NAMES)
def test_discover_rejects_names_it_cannot_provide(requests_mock, name, reason):
    tenant = DataQueryTenant(
        requests_mock, {"account": BOTH_CURSORS, "archived_usage": BOTH_CURSORS}
    )
    with pytest.raises(AirbyteTracedException) as exc:
        SourceZuora().discover(LOGGER, {**CONFIG, "objects_to_discover": ["account", name]})
    assert name.lower() in exc.value.message and reason in exc.value.message
    assert "account" not in exc.value.message
    assert tenant.lookups == ["SHOW TABLES"]


@pytest.mark.parametrize("name, reason", BAD_NAMES)
def test_check_rejects_names_it_cannot_provide(requests_mock, name, reason):
    DataQueryTenant(requests_mock, {"account": BOTH_CURSORS, "archived_usage": BOTH_CURSORS})
    ok, message = SourceZuora().check_connection(
        LOGGER, {**CONFIG, "objects_to_discover": ["account", name]}
    )
    assert ok is False
    assert name.lower() in message and reason in message


def test_error_names_every_bad_entry_at_once(requests_mock):
    DataQueryTenant(requests_mock, {"account": BOTH_CURSORS})
    config = {**CONFIG, "objects_to_discover": ["nope", "archived_usage", "nada"]}
    _, message = SourceZuora().check_connection(LOGGER, config)
    assert all(name in message for name in ("nope", "nada", "archived_usage"))


def test_check_accepts_a_good_list_without_describing(requests_mock):
    tenant = DataQueryTenant(requests_mock, {"account": BOTH_CURSORS})
    config = {**CONFIG, "objects_to_discover": ["Account"]}
    assert SourceZuora().check_connection(LOGGER, config) == (True, None)
    assert tenant.lookups == ["SHOW TABLES"]


def test_discover_rejects_a_listed_object_with_no_queryable_fields(requests_mock):
    # Without a list such an object is quietly left out; a named one must not be.
    DataQueryTenant(requests_mock, {"account": BOTH_CURSORS, "hollow": ()})
    assert [s.name for s in SourceZuora().discover(LOGGER, CONFIG).streams] == ["account"]
    with pytest.raises(AirbyteTracedException, match="hollow"):
        SourceZuora().discover(LOGGER, {**CONFIG, "objects_to_discover": ["account", "hollow"]})


# --- read reuses the configured catalog ---


def test_read_makes_no_lookups_when_the_catalog_has_schemas(requests_mock):
    row = {"id": "1", "updateddate": "2026-02-01T00:00:00+00:00"}
    tenant = DataQueryTenant(
        requests_mock,
        {name: BOTH_CURSORS for name in PRODUCTION_STREAMS},
        rows={name: [row] for name in PRODUCTION_STREAMS},
    )
    messages = read([configured(name) for name in PRODUCTION_STREAMS])
    assert tenant.lookups == []
    assert len(tenant.selects) == 19
    assert all("where updateddate >=" in q for q in tenant.selects)
    assert records(messages) == [row] * 19


def test_read_describes_only_the_stream_whose_catalog_schema_is_empty(requests_mock):
    tenant = DataQueryTenant(requests_mock, {"account": BOTH_CURSORS, "invoice": BOTH_CURSORS})
    read([configured("account"), configured("invoice", columns=())])
    assert tenant.lookups == ["DESCRIBE invoice"]
    assert all("where updateddate >=" in q for q in tenant.selects)


@pytest.mark.parametrize("columns", [("id",), ("id", "createddate")])
def test_read_describes_when_updateddate_was_deselected(requests_mock, columns):
    # Airbyte strips deselected fields from the catalog schema. Trusting it here would
    # silently drop to a full refresh, or switch the cursor to createddate.
    tenant = DataQueryTenant(requests_mock, {"account": BOTH_CURSORS})
    read([configured("account", columns=columns, incremental=False)])
    assert tenant.lookups == ["DESCRIBE account"]
    assert "where updateddate >=" in tenant.selects[0]


def test_read_trusts_createddate_when_discovery_chose_it(requests_mock):
    tenant = DataQueryTenant(requests_mock, {"invoicehistory": ("id", "createddate")})
    read([configured("invoicehistory", ("id", "createddate"), default_cursor=("createddate",))])
    assert tenant.lookups == []
    assert "where createddate >=" in tenant.selects[0]


def test_read_confirms_with_a_describe_that_an_object_has_no_cursor(requests_mock):
    tenant = DataQueryTenant(requests_mock, {"thing": ("id", "name")})
    read([configured("thing", ("id", "name"), default_cursor=(), incremental=False)])
    assert tenant.lookups == ["DESCRIBE thing"]


def saved_state(name, value):
    return [
        AirbyteStateMessage(
            type=AirbyteStateType.STREAM,
            stream=AirbyteStreamState(
                stream_descriptor=StreamDescriptor(name=name),
                stream_state=AirbyteStateBlob(value),
            ),
        )
    ]


def test_read_resumes_saved_state_and_keeps_its_format(requests_mock):
    tenant = DataQueryTenant(
        requests_mock,
        {"account": BOTH_CURSORS},
        rows={"account": [{"id": "1", "updateddate": "2026-06-02T00:00:00+00:00"}]},
    )
    state = saved_state("account", {"updateddate": "2026-06-01T10:20:30+00:00"})
    messages = read([configured("account")], state=state)
    assert "updateddate >= TIMESTAMP '2026-06-01 10:20:30.000000 +0000'" in tenant.selects[0]
    assert last_state(messages) == {"updateddate": "2026-06-02T00:00:00+00:00"}


def test_read_fails_clearly_when_a_table_is_gone_and_still_reads_the_rest(requests_mock):
    tenant = DataQueryTenant(
        requests_mock,
        {"account": BOTH_CURSORS},
        rows={"account": [{"id": "1"}]},
        errors={"select * from gone": "Table 'gone' does not exist"},
    )
    out = []
    catalog = ConfiguredAirbyteCatalogSerializer.load(
        {"streams": [configured("gone"), configured("account")]}
    )
    with pytest.raises(AirbyteTracedException, match="gone"):
        for message in SourceZuora().read(LOGGER, CONFIG, catalog, []):
            out.append(message)
    assert statuses(out, "gone") == ["STARTED", "INCOMPLETE"]
    assert statuses(out, "account")[-1] == "COMPLETE"
    assert tenant.lookups == []


def test_read_never_queries_an_excluded_stream(requests_mock):
    tenant = DataQueryTenant(requests_mock, {"archived_usage": BOTH_CURSORS})
    messages = read([configured("archived_usage")])
    assert statuses(messages, "archived_usage") == ["INCOMPLETE"]
    assert tenant.queries == []


def test_read_skips_an_unreadable_object(requests_mock):
    tenant = DataQueryTenant(
        requests_mock,
        {"account": BOTH_CURSORS},
        errors={"select": "failed to process object"},
    )
    messages = read([configured("account")], config={**CONFIG, "window_in_days": "30"})
    assert records(messages) == []
    assert statuses(messages, "account")[-1] == "COMPLETE"
    assert len(tenant.selects) > 1
    assert tenant.lookups == ["SHOW TABLES"]  # confirmed once, not once per slice


def test_read_does_not_pass_off_a_missing_table_as_a_skip(requests_mock):
    DataQueryTenant(requests_mock, {}, errors={"select": "failed to process object"})
    with pytest.raises(AirbyteTracedException, match="account"):
        read([configured("account")])


def test_read_still_falls_back_to_the_full_object(requests_mock):
    tenant = DataQueryTenant(
        requests_mock,
        {"account": BOTH_CURSORS},
        rows={"account": [{"id": "1"}]},
        errors={"select * from account where": "Column 'updateddate' cannot be resolved"},
    )
    assert records(read([configured("account")])) == [{"id": "1"}]
    assert tenant.selects[-1] == "select * from account"


def test_read_follows_the_catalog_not_the_list(requests_mock):
    # The list narrows discovery. A stream still selected in the connection keeps syncing.
    tenant = DataQueryTenant(requests_mock, {"account": BOTH_CURSORS, "invoice": BOTH_CURSORS})
    read([configured("invoice")], config={**CONFIG, "objects_to_discover": ["account"]})
    assert tenant.lookups == []
    assert len(tenant.selects) == 1


def test_discover_after_read_on_the_same_source_still_looks_up_tables(requests_mock):
    DataQueryTenant(requests_mock, {"account": BOTH_CURSORS, "invoice": BOTH_CURSORS})
    source = SourceZuora()
    catalog = ConfiguredAirbyteCatalogSerializer.load({"streams": [configured("account")]})
    list(source.read(LOGGER, CONFIG, catalog, []))
    assert len(source.discover(LOGGER, CONFIG).streams) == 2


# --- AQuA: the list applies, reads keep their live describe ---


class AquaTenant:
    """A tenant behind AQuA. `described` and `listed` count Describe API calls."""

    def __init__(self, requests_mock, names):
        self.described, self.listed, self.queries = [], 0, []
        self._names = names
        requests_mock.post(f"{BASE}/oauth/token", json={"access_token": "t", "expires_in": 3600})
        requests_mock.get(f"{BASE}/v1/describe", content=self._list)
        requests_mock.get(re.compile(f"{BASE}/v1/describe/"), content=self._describe)
        requests_mock.post(f"{BASE}/v1/batch-query/", json=self._submit)
        requests_mock.get(
            f"{BASE}/v1/batch-query/jobs/j",
            json={"status": "completed", "batches": [{"fileId": "f"}]},
        )
        requests_mock.get(f"{BASE}/v1/file/f", content=b"Order.Id,Account.Id\no-1,a-1\n")

    def _list(self, _request, _context):
        self.listed += 1
        names = "".join(f"<object><name>{n}</name></object>" for n in self._names)
        return f"<objects>{names}</objects>".encode()

    def _describe(self, request, _context):
        self.described.append(request.path.rsplit("/", 1)[1])
        field = (
            "<field><name>{}</name><type>text</type>"
            "<contexts><context>export</context></contexts></field>"
        )
        return (
            f"<object><fields>{field.format('Id')}{field.format('UpdatedDate')}</fields>"
            "<related-objects><object><name>Account</name></object></related-objects></object>"
        ).encode()

    def _submit(self, request, _context):
        self.queries.append(request.json()["queries"][0]["query"])
        return {"id": "j"}


AQUA_CONFIG = {**CONFIG, "query_api": "AQuA"}


def test_aqua_discover_with_a_list_describes_only_those_objects(requests_mock):
    tenant = AquaTenant(requests_mock, ["Order", "Account", "Invoice"])
    config = {**AQUA_CONFIG, "objects_to_discover": ["Order"]}
    assert [s.name for s in SourceZuora().discover(LOGGER, config).streams] == ["order"]
    assert [name.lower() for name in tenant.described] == ["order"]


def test_aqua_rejects_a_data_query_only_name_and_says_which_api(requests_mock):
    AquaTenant(requests_mock, ["Order"])
    ok, message = SourceZuora().check_connection(
        LOGGER, {**AQUA_CONFIG, "objects_to_discover": ["orders"]}
    )
    assert ok is False
    assert "orders" in message and "AQuA" in message


def test_aqua_read_keeps_its_live_describe(requests_mock):
    # Export ZOQL needs canonical names and relationships the catalog does not carry.
    tenant = AquaTenant(requests_mock, ["Order", "Account"])
    messages = read(
        [configured("order")], config={**AQUA_CONFIG, "objects_to_discover": ["account"]}
    )
    assert tenant.listed == 1
    assert [name.lower() for name in tenant.described] == ["order"]
    assert tenant.queries[0].startswith("select *, Account.Id from Order where UpdatedDate >=")
    assert records(messages) == [{"id": "o-1", "accountid": "a-1"}]


def test_aqua_read_of_a_missing_object_keeps_the_cdk_default(requests_mock):
    tenant = AquaTenant(requests_mock, ["Account"])
    assert statuses(read([configured("orders")], config=AQUA_CONFIG), "orders") == ["INCOMPLETE"]
    assert tenant.described == []
