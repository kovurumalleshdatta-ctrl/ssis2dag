"""Emit an Airflow DAG + .sql files from a parsed SSIS Package IR."""
from __future__ import annotations

import re
from pathlib import Path

SUPPORTED = {"ExecuteSQLTask"}
CONTAINERS = {"ForEachLoop", "ForLoop", "Sequence"}


def _pyid(name: str) -> str:
    s = re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()
    return s or "task"


def emit(pkg, out_dir: str | Path) -> dict:
    out = Path(out_dir)
    (out / "sql").mkdir(parents=True, exist_ok=True)
    (out / "dags").mkdir(parents=True, exist_ok=True)

    report = {"supported": [], "stubbed": [], "sql_files": []}
    lines = [
        '"""Auto-generated from SSIS package: ' + pkg.name + '"""',
        "from datetime import datetime",
        "from airflow import DAG",
        "from airflow.operators.empty import EmptyOperator",
        "from airflow.providers.google.cloud.operators.bigquery import (",
        "    BigQueryInsertJobOperator,",
        ")",
        "from airflow.utils.task_group import TaskGroup",
        "",
        f'with DAG(',
        f'    dag_id="{_pyid(pkg.name)}",',
        '    start_date=datetime(2024, 1, 1),',
        '    schedule=None,',
        '    catchup=False,',
        f'    tags=["ssis", "generated"],',
        ') as dag:',
    ]

    ids = {}

    def walk(tasks, indent):
        pad = "    " * indent
        for t in tasks:
            vid = _pyid(t.name)
            ids[t.ref_id] = vid
            if t.kind in CONTAINERS:
                lines.append(f'{pad}with TaskGroup("{vid}") as {vid}:')
                if t.children:
                    walk(t.children, indent + 1)
                else:
                    lines.append(f'{pad}    pass')
            elif t.kind == "ExecuteSQLTask" and t.sql:
                fn = f"{vid}.sql"
                (out / "sql" / fn).write_text(t.sql, encoding="utf-8")
                report["sql_files"].append(fn)
                report["supported"].append(t.name)
                lines.append(f'{pad}{vid} = BigQueryInsertJobOperator(')
                lines.append(f'{pad}    task_id="{vid}",')
                lines.append(f'{pad}    configuration={{"query": {{')
                lines.append(f'{pad}        "query": "{{{{ include_sql(\'{fn}\') }}}}",')
                lines.append(f'{pad}        "useLegacySql": False,')
                lines.append(f'{pad}    }}}},')
                lines.append(f'{pad})')
            else:
                report["stubbed"].append({"task": t.name, "kind": t.kind})
                lines.append(f'{pad}# TODO unsupported: {t.kind}')
                lines.append(f'{pad}{vid} = EmptyOperator(task_id="{vid}")')

    walk(pkg.tasks, 1)

    if pkg.edges:
        lines.append("")
        for e in pkg.edges:
            a, b = ids.get(e.from_task), ids.get(e.to_task)
            if a and b:
                lines.append(f'    {a} >> {b}')
                if e.airflow_trigger_rule != "all_success":
                    lines.append(
                        f'    {b}.trigger_rule = "{e.airflow_trigger_rule}"'
                    )

    dag_file = out / "dags" / f"dag_{_pyid(pkg.name)}.py"
    dag_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    report["dag_file"] = str(dag_file)
    return report
