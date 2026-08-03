"""
Tests for the DTSX parser.

Each test corresponds to a claim made in the README. They are written against
real Visual Studio 2022 output and the structures observed in the SSIS packages
shipped with SQL Server, not hand-invented XML.
"""
from pathlib import Path

import pytest

from parser.dtsx_parser import EvalOp, Outcome, parse

FIXTURES = Path(__file__).parent / "fixtures"
SIMPLE = FIXTURES / "simple_sql_task.dtsx"
NESTED = FIXTURES / "nested_containers.dtsx"


@pytest.fixture(scope="module")
def simple():
    return parse(SIMPLE)


@pytest.fixture(scope="module")
def nested():
    return parse(NESTED)


# --- namespaces -------------------------------------------------------------
def test_package_metadata_is_read(simple):
    """DTS namespace URI has no http:// scheme. If it were assumed, every
    lookup would silently miss and the package would parse as empty."""
    assert simple.dtsid.startswith("{")
    assert simple.format_version == "8"


def test_task_payload_read_from_its_own_namespace(simple):
    """SQL lives in the SQLTask namespace, declared inline on SqlTaskData,
    as an attribute rather than element text."""
    task = next(iter(simple.walk()))
    assert task.sql == "SELECT 1"


# --- the CDATA trap ---------------------------------------------------------
def test_design_time_layout_is_not_mistaken_for_a_task(simple):
    """DTS:DesignTimeProperties contains a CDATA block whose NodeLayout Id
    duplicates the real task's refId. Discovering tasks via .iter() finds
    each task twice."""
    assert len(list(simple.walk())) == 1


# --- kind normalisation -----------------------------------------------------
def test_container_kinds_are_normalised(nested):
    """Containers use STOCK:*, tasks use Microsoft.*. Both normalise to one
    vocabulary so emitters branch on a single set of names."""
    kinds = {t.name: t.kind for t in nested.walk()}
    assert kinds["LOOP"] == "ForEachLoop"
    assert kinds["SEQ"] == "Sequence"
    assert kinds["DFT"] == "DataFlow"
    assert kinds["SQLProc"] == "ExecuteSQLTask"


def test_containers_are_flagged(nested):
    by_name = {t.name: t for t in nested.walk()}
    assert by_name["LOOP"].is_container
    assert by_name["SEQ"].is_container
    assert not by_name["DFT"].is_container


def test_containers_nest(nested):
    loop = nested.tasks[0]
    seq = loop.children[0]
    assert seq.children[0].name == "DFT"


# --- precedence decoding ----------------------------------------------------
def test_precedence_outcome_decoded_from_integer(nested):
    """DTS:Value is an integer code, not a label. 2 means Completion."""
    edge = nested.edges[0]
    assert edge.outcome is Outcome.COMPLETION


def test_eval_op_decoded_from_integer(nested):
    """EvalOp 3 = ExpressionAndConstraint: both outcome and expression apply."""
    edge = nested.edges[0]
    assert edge.eval_op is EvalOp.EXPRESSION_AND_CONSTRAINT
    assert edge.expression == "@[User::LoggingLevel]>=1"


@pytest.mark.parametrize(
    "outcome,logical_and,expected",
    [
        (Outcome.SUCCESS, True, "all_success"),
        (Outcome.FAILURE, True, "all_failed"),
        (Outcome.COMPLETION, True, "all_done"),
        (Outcome.SUCCESS, False, "one_success"),
        (Outcome.FAILURE, False, "one_failed"),
        (Outcome.COMPLETION, False, "one_done"),
    ],
)
def test_trigger_rule_mapping(outcome, logical_and, expected):
    """A Failure constraint mapped as success produces a DAG that imports
    cleanly and behaves wrongly. This mapping is the guard against that."""
    from parser.dtsx_parser import PrecedenceEdge

    edge = PrecedenceEdge(
        from_task="a", to_task="b", outcome=outcome, logical_and=logical_and
    )
    assert edge.airflow_trigger_rule == expected


# --- connections ------------------------------------------------------------
def test_connection_guid_resolves_to_name(nested):
    """Tasks reference connections by DTSID; managers are keyed by refId.
    Without a lookup the two never join up."""
    task = next(t for t in nested.walk() if t.name == "SQLProc")
    assert task.connection_ref == "{EB751A21-60C6-4BD9-AF00-8F743F8FA2FD}"
    assert task.connection_name == "ConfigConnection"


def test_connection_string_extracted(nested):
    cm = nested.connections[0]
    assert "Initial Catalog=msdb" in cm.connection_string


# --- stored procedures ------------------------------------------------------
def test_odbc_call_syntax_flagged_as_stored_procedure(nested):
    """{ call [dbo].[sp_x] (?) } is ODBC escape syntax. sqlglot cannot parse
    it as T-SQL, so it must be routed differently."""
    task = next(t for t in nested.walk() if t.name == "SQLProc")
    assert task.is_stored_procedure


def test_plain_select_not_flagged(simple):
    task = next(iter(simple.walk()))
    assert not task.is_stored_procedure
