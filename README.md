# ssis2dag

Converts SSIS packages (`.dtsx`) into Airflow DAGs targeting BigQuery, with a coverage report that names every task it could not convert.

```bash
python convert.py path/to/package.dtsx
python convert.py path/to/folder/ --out output
```

```
[OK]   SqlTraceCollect.dtsx        7/8 tasks converted (88%)
       ! stubbed: TRC - Generate Trace Start Script (TraceStartScriptTask)
```

Output: `output/dags/dag_<package>.py`, `output/sql/*.sql`, `output/conversion_report.json`.

## Results

Run against the eight SSIS packages that ship with SQL Server 2022 (`MSSQL/Install/`) — real Microsoft-authored production packages, not synthetic fixtures.

| Package | Converted |
|---|---|
| SqlTraceCollect | 7/8 (88%) |
| PerfCountersCollect | 3/4 (75%) |
| QueryActivityCollect | 2/3 (67%) |
| SqlTraceUpload | 11/17 (65%) |
| TSQLQueryCollect | 2/4 (50%) |
| TSQLQueryUpload | 1/2 (50%) |
| QueryActivityUpload | 7/18 (39%) |
| PerfCountersUpload | 3/9 (33%) |

**36/65 tasks (55%), zero crashes.**

The percentages are deliberately unflattering. A converter that silently mistranslates is worse than one that reports a gap, so anything unrecognised becomes an `EmptyOperator` with a `# TODO unsupported:` marker and an entry in the report.

## What it converts

| SSIS | Airflow |
|---|---|
| Execute SQL Task | `BigQueryInsertJobOperator` + extracted `.sql` |
| Sequence / ForEach / For containers | nested `TaskGroup` |
| Precedence constraints | task dependencies |
| Success / Failure / Completion outcomes | `all_success` / `all_failed` / `all_done` |
| `LogicalAnd=False` | `one_*` trigger rules |
| Connection managers | resolved name + connection string |
| Everything else | stub + report entry |

## Findings

Four things about the DTSX format that are not obvious from the file and cost real debugging time.

**Namespace URIs have no scheme.** Microsoft declares `xmlns:DTS="www.microsoft.com/SqlServer/Dts"` — no `http://`. A parser that assumes a scheme matches nothing and returns an empty package without erroring.

**Task payloads live in per-task namespaces.** The SQL of an Execute SQL Task is not under `DTS:` — it is `SQLTask:SqlStatementSource`, an attribute on `SQLTask:SqlTaskData`, in a namespace declared inline on that element. Data Flow Tasks use `pipeline:`. Register only `DTS:` and you will find every task and read none of their contents.

**Precedence outcomes are integer-encoded.** `DTS:Value="2"` means Completion, not the string it appears to be (`0`=Success, `1`=Failure, `2`=Completion). `DTS:EvalOp` is likewise an integer (`1`=Constraint, `2`=Expression, `3`=ExpressionAndConstraint, `4`=ExpressionOrConstraint), and determines whether the outcome, the expression, or both are honoured.

This one matters. `SqlTraceCollect` contains a Failure-outcome constraint implementing "if the trace is not running, recreate it":

```python
sql_check_if_trace_is_running >> sql_recreate_trace
sql_recreate_trace.trigger_rule = "all_failed"
```

Treating `Value` as an opaque string emits this as a default success dependency. The DAG imports cleanly, runs without error, and recreates the trace at exactly the wrong times — a silent semantic corruption with no failure signal.

**Older packages are UTF-16.** The SQL Server 2022 packages carry a `0xFF 0xFE` BOM. `ElementTree.parse()` handles this correctly by reading bytes and honouring the XML declaration; `open(path, encoding="utf-8")` does not.

There is also a trap in the layout metadata: `DTS:DesignTimeProperties` contains a CDATA block whose `NodeLayout` elements carry the same `Id` values as the real tasks. Discovering tasks with `.iter()` finds each one twice. The parser uses explicit `find`/`findall` paths, with a regression test covering it.

## Limitations

**Data flow internals are not parsed.** `Microsoft.Pipeline` tasks appear in the DAG with correct dependencies but stubbed bodies. The component graph inside (`OLEDBSource`, `Lookup`, `DerivedColumn`, `MergeJoin`, `ConditionalSplit`, `Multicast`, ...) chains via `<path>` elements and requires a topological walk plus column-level metadata to generate SQL. This is the largest remaining gap — roughly 11 of 29 stubs.

**Converging edges overwrite trigger rules.** SSIS attaches constraints to edges; Airflow attaches trigger rules to tasks. When two edges with different outcomes converge on one task, the emitter assigns twice and the last write wins. This is a genuine impedance mismatch between the two models, not only an implementation bug — reconciling per-target is the fix, but some SSIS graphs have no faithful Airflow equivalent.

**`include_sql()` is a placeholder.** The emitted operators reference a helper that does not exist. Wiring this up properly means setting `template_searchpath` on the DAG and referencing the `.sql` filename directly, which Airflow resolves natively.

**Some components cannot be converted at all**, and the tool says so rather than guessing:

- `OLEDBCommand` executes per-row; no set-based equivalent exists without changing semantics
- `CacheWindowMaintainanceTask`, `TraceStartScriptTask`, `GenerateTSQLPackageTask` are Microsoft-internal custom components with no public specification
- Script Tasks contain arbitrary C#; a translation can be drafted but not guaranteed equivalent

## Design

```
.dtsx (XML)  →  parser/  →  IR (pydantic)  →  emitters/  →  dag_*.py + *.sql + report
```

Parsing is deterministic — no LLM anywhere in the path. The same package converts identically every run, which matters for a migration tool whose output is reviewed by hand. Judgment-dependent work (Script Task translation, unrecognised components) is deliberately left to the report rather than guessed at.

The IR is the load-bearing piece: parser and emitters both talk to it, so retargeting to Snowflake or dbt means writing an emitter, not touching the parser.

## Prior art

[SSISMig](https://github.com/melissachen09/SSISMig) covers similar ground (SSIS → Airflow + dbt, Apache 2.0). It was evaluated and not adopted: its test suite does not collect (14 import errors), and its data flow parser returns zero components on its own bundled fixture — it finds the Data Flow Task, then reads nothing from it, which is the namespace issue described above. Its IR model design is good and informed this one.

Microsoft's `[MS-DTSX]` open specification is the authoritative reference for the format and worth reading before extending the parser.

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Requires Python 3.11. Airflow is not needed to run the converter — only to execute the DAGs it produces.
