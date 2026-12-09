"""
Flask dashboard for the bikezelo pipeline monitor.

Serves two JSON endpoints polled by the browser:
  /data/rows     — returns new rows since last poll (every 3 s); rows arrive unvalidated (white)
  /data/validate — runs Great Expectations against the full DB (every 10 s); returns row colours + stats

rules.py is hot-reloaded each validation cycle so students can edit rules without restarting the app.
"""
from flask import Flask, render_template, jsonify, request
import pandas as pd
import great_expectations as gx
import sqlite3
import os
import importlib
import logging
import math
import sys
import threading
import traceback

from qapha_ping import ping_qapha, vm_name

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("bikezelo")

app = Flask(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "data", "orders.db")

TICKER_ROWS = 50

VM_NAME = vm_name()  # shown in the header so a learner can tell the tutor which qapha row is theirs
SLA_ERROR_RATE_THRESHOLD = 12.0  # percent; must match SLA_TARGET in templates/index.html

_sla_breached = False  # tracks last known state so we only ping on OK -> breach


def ping_qapha_sla_breach(error_rate, total, errors):
    ping_qapha(f"SLA {error_rate}% ({errors}/{total})")


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    return conn


def read_db():
    try:
        conn = get_db()
        df = pd.read_sql_query("SELECT * FROM orders ORDER BY row_id ASC", conn)
        conn.close()
        return df
    except Exception as e:
        logger.error("DB read error: %s", e)
        return pd.DataFrame(columns=["row_id", "timestamp", "customer_id", "order_amount", "status"])


def _run_suite(context, df, batch_definition, suite, definition_name):
    """
    Run a single GE suite against df.
    Returns a set of row_ids that failed.
    """
    failed_indices = set()

    if len(suite.expectations) == 0:
        return failed_indices

    validation_definition = context.validation_definitions.add(
        gx.ValidationDefinition(
            name=definition_name,
            data=batch_definition,
            suite=suite,
        )
    )

    result = validation_definition.run(batch_parameters={"dataframe": df})

    for exp_result in result.results:
        if not exp_result.success:
            exp_type = exp_result.expectation_config.type
            col = exp_result.expectation_config.kwargs.get("column")

            if exp_type == "expect_column_values_to_not_be_null":
                mask = df[col].isna() | (df[col].astype(str).str.strip() == "")
                failed_indices.update(df[mask]["row_id"].tolist())

            elif exp_type == "expect_column_values_to_be_between":
                min_val = exp_result.expectation_config.kwargs.get("min_value")
                max_val = exp_result.expectation_config.kwargs.get("max_value")
                col_numeric = pd.to_numeric(df[col], errors="coerce")
                if min_val is not None:
                    failed_indices.update(df[col_numeric < min_val]["row_id"].tolist())
                if max_val is not None:
                    failed_indices.update(df[col_numeric > max_val]["row_id"].tolist())

            elif exp_type == "expect_column_values_to_be_in_set":
                value_set = exp_result.expectation_config.kwargs.get("value_set", [])
                mask = ~df[col].isin(value_set)
                failed_indices.update(df[mask]["row_id"].tolist())

            elif exp_type == "expect_column_values_to_match_regex":
                regex = exp_result.expectation_config.kwargs.get("regex")
                mask = ~df[col].astype(str).str.match(regex, na=False)
                failed_indices.update(df[mask]["row_id"].tolist())

            elif exp_type == "expect_column_values_to_be_unique":
                mask = df[col].duplicated(keep=False) & df[col].notna()
                failed_indices.update(df[mask]["row_id"].tolist())

            elif exp_type == "expect_column_value_lengths_to_be_between":
                min_val = exp_result.expectation_config.kwargs.get("min_value")
                max_val = exp_result.expectation_config.kwargs.get("max_value")
                lengths = df[col].fillna("").astype(str).str.len()
                if min_val is not None:
                    failed_indices.update(df[lengths < min_val]["row_id"].tolist())
                if max_val is not None:
                    failed_indices.update(df[lengths > max_val]["row_id"].tolist())

    return failed_indices


def run_validation(df):
    """
    Run both GE suites against the whole DataFrame.
    Returns (results, rules_error): results is a dict of row_id -> "pass", "warn",
    or "fail" (fail takes priority over warn). If rules.py can't be loaded or run,
    every row is "unchecked" and rules_error describes the problem.
    """
    if df.empty:
        return {}

    try:
        if "rules" in sys.modules:
            importlib.reload(sys.modules["rules"])
        else:
            import rules  # noqa: F401

        import rules as rules_module

        # Fresh ephemeral context each run — no "already exists" issues
        context = gx.get_context(mode="ephemeral")

        # Set up data source once, shared by both suites
        data_source = context.data_sources.add_pandas(name="bikezelo")
        data_asset = data_source.add_dataframe_asset(name="orders")
        batch_definition = data_asset.add_batch_definition_whole_dataframe("orders_batch")

        # Build and run fail suite
        fail_suite = context.suites.add(gx.ExpectationSuite(name="bikezelo_fail_suite"))
        fail_suite = rules_module.get_failures(fail_suite)

        # Build and run warn suite
        warn_suite = context.suites.add(gx.ExpectationSuite(name="bikezelo_warn_suite"))
        warn_suite = rules_module.get_warnings(warn_suite)

        failed_ids = _run_suite(context, df, batch_definition, fail_suite, "bikezelo_fail_validation")
        warned_ids = _run_suite(context, df, batch_definition, warn_suite, "bikezelo_warn_validation")

        # Build result dict - fail takes priority over warn
        results = {}
        for row_id in df["row_id"].dropna():
            rid = int(row_id)
            if rid in failed_ids:
                results[rid] = "fail"
            elif rid in warned_ids:
                results[rid] = "warn"
            else:
                results[rid] = "pass"

        return results, None

    except Exception as e:
        message = describe_rules_error(e)
        logger.error("Validation error: %s", message)
        # Fail loud, not open: these rows were not checked, so don't call them "pass"
        return {int(row_id): "unchecked" for row_id in df["row_id"].dropna()}, message


def describe_rules_error(e):
    """
    Turn an exception from loading/running rules.py into a short message
    that points the student at the line to fix.
    """
    if isinstance(e, SyntaxError) and e.filename and e.filename.endswith("rules.py"):
        return f"line {e.lineno}: {e.msg}"

    # Runtime error - report the deepest frame inside rules.py, if any
    rules_frames = [f for f in traceback.extract_tb(e.__traceback__) if f.filename.endswith("rules.py")]
    if rules_frames:
        return f"line {rules_frames[-1].lineno}: {type(e).__name__}: {e}"

    return f"{type(e).__name__}: {e}"


def calculate_forecast(df):
    try:
        df["timestamp"] = pd.to_datetime(df["timestamp"], format="%Y-%m-%dT%H:%M:%S", errors="coerce")
        df_valid = df.dropna(subset=["timestamp"])
        if len(df_valid) < 2:
            return {"rows_per_min": 0, "forecast_per_hour": 0}

        earliest = df_valid["timestamp"].min()
        latest = df_valid["timestamp"].max()
        elapsed_minutes = (latest - earliest).total_seconds() / 60

        if elapsed_minutes < 0.1:
            return {"rows_per_min": 0, "forecast_per_hour": 0}

        rows_per_min = round(len(df_valid) / elapsed_minutes, 1)
        forecast_per_hour = round(rows_per_min * 60)

        return {"rows_per_min": rows_per_min, "forecast_per_hour": forecast_per_hour}
    except Exception:
        return {"rows_per_min": 0, "forecast_per_hour": 0}


@app.route("/")
def index():
    return render_template("index.html", sla_target=SLA_ERROR_RATE_THRESHOLD, vm_name=VM_NAME)


@app.route("/data/rows")
def get_rows():
    """
    Fast endpoint - returns new rows since last_row_id.
    Called every 3 seconds. Rows return as white (unvalidated).
    """
    last_row_id = int(request.args.get("after", 0))

    df = read_db()
    if df.empty:
        return jsonify({"rows": [], "max_row_id": 0})

    new_rows = df[df["row_id"] > last_row_id]
    new_rows = new_rows.tail(TICKER_ROWS)

    max_row_id = int(df["row_id"].max())

    rows = new_rows.to_dict(orient="records")
    for row in rows:
        row["row_id"] = int(row["row_id"])
        row["status_class"] = "white"
        # Replace NaN with None so it serialises as null in JSON.
        # Check float explicitly — pd.isna() raises on non-scalar types.
        for key, val in row.items():
            if isinstance(val, float) and math.isnan(val):
                row[key] = None

    return jsonify({"rows": rows, "max_row_id": max_row_id})


@app.route("/data/validate")
def get_validation():
    """
    Slow endpoint - runs both GE suites against whole DB contents.
    Called every 10 seconds.
    """
    df = read_db()

    if df.empty:
        return jsonify({
            "results": {},
            "stats": {"total": 0, "passed": 0, "warnings": 0, "errors": 0, "error_rate": 0.0},
            "forecast": {"rows_per_min": 0, "forecast_per_hour": 0},
        })

    results, rules_error = run_validation(df)

    total = len(results)
    if rules_error:
        # Rules didn't run - there are no counts, so send None ("-") rather than 0
        passed = warnings = errors = error_rate = None
    else:
        passed = sum(1 for v in results.values() if v == "pass")
        warnings = sum(1 for v in results.values() if v == "warn")
        errors = sum(1 for v in results.values() if v == "fail")
        error_rate = round((errors / total) * 100, 1) if total > 0 else 0.0

    global _sla_breached
    if error_rate is not None:  # None = rules.py broken, rate unknown: leave breach state as is
        breached_now = error_rate > SLA_ERROR_RATE_THRESHOLD
        if breached_now and not _sla_breached:
            ping_qapha_sla_breach(error_rate, total, errors)
        _sla_breached = breached_now

    forecast = calculate_forecast(df)

    return jsonify({
        "results": results,
        "stats": {
            "total": total,
            "passed": passed,
            "warnings": warnings,
            "errors": errors,
            "error_rate": error_rate,
        },
        "forecast": forecast,
        "rules_error": rules_error,
    })


if __name__ == "__main__":
    # debug=True re-runs this block in a reloader child, once at launch and again on
    # every save of rules.py. WERKZEUG_RUN_MAIN is only set in that child, so the
    # parent pings once per launch and the child once per save - letting the tutor
    # see who is working. Threaded so a slow qapha never delays the restart.
    source = "bikezelo-save" if os.environ.get("WERKZEUG_RUN_MAIN") == "true" else "bikezelo-start"
    threading.Thread(target=ping_qapha, args=(source,), daemon=True).start()
    app.run(host='0.0.0.0', port=5000, debug=True)
