"""
dtsx_parser — parse SSIS .dtsx packages into a typed IR.

Built against real VS2022-generated XML, not guesses.
"""
from __future__ import annotations

import xml.etree.ElementTree as ET
import re
from enum import Enum
from pathlib import Path
from typing import Optional

from pydantic import BaseModel, Field

# --- Namespaces -------------------------------------------------------------
# Note: NO http:// prefix. Microsoft declares these bare.
NS = {
    "DTS": "www.microsoft.com/SqlServer/Dts",
    "SQLTask": "www.microsoft.com/sqlserver/dts/tasks/sqltask",
    "pipeline": "www.microsoft.com/sqlserver/dts/tasks/pipelinetask",
}


def _q(prefix: str, name: str) -> str:
    """Build a Clark-notation qualified name: {uri}local"""
    return f"{{{NS[prefix]}}}{name}"


def _attr(el: ET.Element, prefix: str, name: str) -> Optional[str]:
    return el.get(_q(prefix, name))


# --- Enums ------------------------------------------------------------------
class Outcome(str, Enum):
    """DTS:Value on a precedence constraint. Encoded as an integer in the XML."""
    SUCCESS = "Success"
    FAILURE = "Failure"
    COMPLETION = "Completion"


_OUTCOME_BY_CODE = {"0": Outcome.SUCCESS, "1": Outcome.FAILURE, "2": Outcome.COMPLETION}


class EvalOp(str, Enum):
    """DTS:EvalOp. Determines whether Value, Expression, or both are honoured."""
    CONSTRAINT = "Constraint"
    EXPRESSION = "Expression"
    EXPRESSION_AND_CONSTRAINT = "ExpressionAndConstraint"
    EXPRESSION_OR_CONSTRAINT = "ExpressionOrConstraint"


_EVALOP_BY_CODE = {
    "1": EvalOp.CONSTRAINT,
    "2": EvalOp.EXPRESSION,
    "3": EvalOp.EXPRESSION_AND_CONSTRAINT,
    "4": EvalOp.EXPRESSION_OR_CONSTRAINT,
}

# Containers use STOCK:*, tasks use Microsoft.*. Normalise both to one vocabulary.
_KIND_ALIASES = {
    "STOCK:FOREACHLOOP": "ForEachLoop",
    "STOCK:FORLOOP": "ForLoop",
    "STOCK:SEQUENCE": "Sequence",
    "Pipeline": "DataFlow",
}

# ODBC call escape: { call [dbo].[sp_x] (?, ?) }
_ODBC_CALL = re.compile(r"^\s*\{\s*(\?\s*=\s*)?call\s", re.I)


# --- IR ---------------------------------------------------------------------
class ConnectionManager(BaseModel):
    ref_id: str
    name: str
    dtsid: str = ""
    creation_name: str = ""
    connection_string: Optional[str] = None


class Task(BaseModel):
    ref_id: str = Field(description=r"Hierarchical id, e.g. Package\SQL_Load")
    name: str
    executable_type: str = Field(description="e.g. Microsoft.ExecuteSQLTask")
    description: Optional[str] = None
    disabled: bool = False
    sql: Optional[str] = None
    connection_ref: Optional[str] = Field(default=None, description="Raw DTSID GUID")
    connection_name: Optional[str] = Field(default=None, description="Resolved name")
    is_stored_procedure: bool = False
    children: list["Task"] = Field(default_factory=list)

    @property
    def kind(self) -> str:
        """Normalised type: ExecuteSQLTask, DataFlow, ForEachLoop, Sequence."""
        raw = self.executable_type
        if raw in _KIND_ALIASES:
            return _KIND_ALIASES[raw]
        short = raw.split(".")[-1]
        return _KIND_ALIASES.get(short, short)

    @property
    def is_container(self) -> bool:
        return self.kind in {"ForEachLoop", "ForLoop", "Sequence"}


class PrecedenceEdge(BaseModel):
    from_task: str
    to_task: str
    eval_op: EvalOp = EvalOp.CONSTRAINT
    outcome: Outcome = Outcome.SUCCESS
    expression: Optional[str] = None
    logical_and: bool = True

    @property
    def airflow_trigger_rule(self) -> str:
        """Map SSIS outcome onto an Airflow trigger_rule."""
        if not self.logical_and:
            return {
                Outcome.SUCCESS: "one_success",
                Outcome.FAILURE: "one_failed",
                Outcome.COMPLETION: "one_done",
            }[self.outcome]
        return {
            Outcome.SUCCESS: "all_success",
            Outcome.FAILURE: "all_failed",
            Outcome.COMPLETION: "all_done",
        }[self.outcome]


class Package(BaseModel):
    name: str
    dtsid: str = ""
    format_version: Optional[str] = None
    product_version: Optional[str] = None
    creation_date: Optional[str] = None
    connections: list[ConnectionManager] = Field(default_factory=list)
    tasks: list[Task] = Field(default_factory=list)
    edges: list[PrecedenceEdge] = Field(default_factory=list)

    def walk(self):
        """Yield every task, recursing into containers."""
        def _rec(ts):
            for t in ts:
                yield t
                yield from _rec(t.children)
        yield from _rec(self.tasks)


# --- Parser -----------------------------------------------------------------
class DtsxParser:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        # ET handles the UTF-8 BOM; encoding comes from the XML declaration.
        self.root = ET.parse(self.path).getroot()

    def parse(self) -> Package:
        pkg = Package(
            name=_attr(self.root, "DTS", "ObjectName") or self.path.stem,
            dtsid=_attr(self.root, "DTS", "DTSID") or "",
            product_version=_attr(self.root, "DTS", "LastModifiedProductVersion"),
            creation_date=_attr(self.root, "DTS", "CreationDate"),
            format_version=self._package_format_version(),
            connections=self._connections(),
        )
        pkg.tasks = self._executables(self.root)
        pkg.edges = self._edges(self.root)
        self._resolve_connections(pkg)
        return pkg

    @staticmethod
    def _resolve_connections(pkg: "Package") -> None:
        """Tasks reference connections by DTSID; managers are keyed by name."""
        by_guid = {c.dtsid: c.name for c in pkg.connections if c.dtsid}
        for t in pkg.walk():
            if t.connection_ref:
                t.connection_name = by_guid.get(t.connection_ref)

    # -- pieces --
    def _package_format_version(self) -> Optional[str]:
        for p in self.root.findall(_q("DTS", "Property")):
            if _attr(p, "DTS", "Name") == "PackageFormatVersion":
                return (p.text or "").strip()
        return None

    def _connections(self) -> list[ConnectionManager]:
        out = []
        holder = self.root.find(_q("DTS", "ConnectionManagers"))
        if holder is None:
            return out
        for cm in holder.findall(_q("DTS", "ConnectionManager")):
            cs = None
            od = cm.find(_q("DTS", "ObjectData"))
            if od is not None:
                inner = od.find(_q("DTS", "ConnectionManager"))
                if inner is not None:
                    cs = _attr(inner, "DTS", "ConnectionString")
            out.append(ConnectionManager(
                ref_id=_attr(cm, "DTS", "refId") or "",
                name=_attr(cm, "DTS", "ObjectName") or "",
                dtsid=_attr(cm, "DTS", "DTSID") or "",
                creation_name=_attr(cm, "DTS", "CreationName") or "",
                connection_string=cs,
            ))
        return out

    def _executables(self, parent: ET.Element) -> list[Task]:
        """Direct children only — recursion handles containers."""
        holder = parent.find(_q("DTS", "Executables"))
        if holder is None:
            return []

        tasks = []
        for ex in holder.findall(_q("DTS", "Executable")):
            t = Task(
                ref_id=_attr(ex, "DTS", "refId") or "",
                name=_attr(ex, "DTS", "ObjectName") or "",
                executable_type=_attr(ex, "DTS", "ExecutableType") or "",
                description=_attr(ex, "DTS", "Description"),
                disabled=(_attr(ex, "DTS", "Disabled") or "").lower() == "true",
            )
            self._task_payload(ex, t)
            t.children = self._executables(ex)   # containers nest
            tasks.append(t)
        return tasks

    def _task_payload(self, ex: ET.Element, t: Task) -> None:
        """Task-specific data lives under ObjectData in its OWN namespace."""
        od = ex.find(_q("DTS", "ObjectData"))
        if od is None:
            return

        sql_node = od.find(_q("SQLTask", "SqlTaskData"))
        if sql_node is not None:
            t.sql = _attr(sql_node, "SQLTask", "SqlStatementSource")
            t.connection_ref = _attr(sql_node, "SQLTask", "Connection")
            flag = (_attr(sql_node, "SQLTask", "IsStoredProcedure") or "").lower()
            t.is_stored_procedure = (
                flag == "true" or bool(t.sql and _ODBC_CALL.match(t.sql))
            )

    def _edges(self, parent: ET.Element) -> list[PrecedenceEdge]:
        out = []
        for holder in parent.iter(_q("DTS", "PrecedenceConstraints")):
            for pc in holder.findall(_q("DTS", "PrecedenceConstraint")):
                raw_val = _attr(pc, "DTS", "Value")
                raw_op = _attr(pc, "DTS", "EvalOp")
                out.append(PrecedenceEdge(
                    from_task=_attr(pc, "DTS", "From") or "",
                    to_task=_attr(pc, "DTS", "To") or "",
                    outcome=_OUTCOME_BY_CODE.get(raw_val or "0", Outcome.SUCCESS),
                    eval_op=_EVALOP_BY_CODE.get(raw_op or "1", EvalOp.CONSTRAINT),
                    expression=_attr(pc, "DTS", "Expression"),
                    logical_and=(_attr(pc, "DTS", "LogicalAnd") or "True").lower() == "true",
                ))
        return out


def parse(path: str | Path) -> Package:
    return DtsxParser(path).parse()


if __name__ == "__main__":
    import sys, json
    pkg = parse(sys.argv[1])
    print(json.dumps(pkg.model_dump(), indent=2, default=str))
