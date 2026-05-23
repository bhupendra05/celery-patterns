"""Data pipeline tasks using Celery canvas primitives.

Canvas primitives:
- chain (|): sequential execution, output feeds next task
- group: parallel execution
- chord: parallel group + callback when all complete
- chunks: split iterable into N pieces

Use cases:
- ETL pipelines
- Report generation
- Data processing workflows
"""
import time
import random
from typing import List, Dict, Any, Optional

from celery import chain, chord, group
from celery.utils.log import get_task_logger
from celery_app import app

logger = get_task_logger(__name__)


# ─────────────────────────── ETL Tasks ─────────────────────────────────

@app.task(name="tasks.data_pipeline.extract_data", queue="pipeline")
def extract_data(source: str, filters: Optional[Dict] = None) -> Dict[str, Any]:
    """Extract data from a source (DB, API, file, etc.)."""
    logger.info(f"Extracting from {source}")
    time.sleep(random.uniform(0.2, 0.5))  # simulate I/O

    # Simulate extracted data
    rows = random.randint(500, 2000)
    return {
        "source": source,
        "rows": rows,
        "columns": ["id", "name", "value", "timestamp"],
        "sample": [{"id": i, "value": random.random()} for i in range(5)],
    }


@app.task(name="tasks.data_pipeline.transform_data", queue="pipeline")
def transform_data(data: Dict[str, Any], rules: Optional[Dict] = None) -> Dict[str, Any]:
    """Transform extracted data — clean, normalize, enrich."""
    logger.info(f"Transforming {data.get('rows', 0)} rows from {data.get('source')}")
    time.sleep(random.uniform(0.1, 0.3))

    return {
        **data,
        "transformed": True,
        "rows_after_filter": int(data.get("rows", 0) * 0.95),  # 5% filtered out
        "applied_rules": list((rules or {}).keys()),
    }


@app.task(name="tasks.data_pipeline.load_data", queue="pipeline")
def load_data(data: Dict[str, Any], destination: str = "warehouse") -> Dict[str, Any]:
    """Load transformed data into destination."""
    logger.info(f"Loading {data.get('rows_after_filter', data.get('rows', 0))} rows to {destination}")
    time.sleep(random.uniform(0.1, 0.4))

    return {
        **data,
        "destination": destination,
        "loaded": True,
        "rows_loaded": data.get("rows_after_filter", data.get("rows", 0)),
    }


@app.task(name="tasks.data_pipeline.validate_data", queue="pipeline")
def validate_data(data: Dict[str, Any]) -> Dict[str, Any]:
    """Validate data quality after loading."""
    rows = data.get("rows_loaded", 0)
    has_nulls = random.random() < 0.1
    return {
        **data,
        "validated": True,
        "null_count": random.randint(0, 10) if has_nulls else 0,
        "quality_score": round(random.uniform(0.92, 1.0), 3),
    }


@app.task(name="tasks.data_pipeline.aggregate_results", queue="pipeline")
def aggregate_results(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Aggregate results from multiple pipeline runs (chord callback)."""
    total_rows = sum(r.get("rows_loaded", 0) for r in results)
    sources = [r.get("source") for r in results if r.get("source")]
    avg_quality = sum(r.get("quality_score", 1.0) for r in results) / len(results) if results else 0

    return {
        "total_sources": len(results),
        "total_rows_processed": total_rows,
        "sources": sources,
        "avg_quality_score": round(avg_quality, 3),
        "all_succeeded": all(r.get("validated") for r in results),
    }


@app.task(name="tasks.data_pipeline.send_pipeline_report", queue="pipeline")
def send_pipeline_report(aggregate: Dict[str, Any], pipeline_id: str) -> Dict[str, Any]:
    """Send pipeline completion report."""
    logger.info(f"Pipeline {pipeline_id} completed: {aggregate.get('total_rows_processed')} rows")
    return {
        "pipeline_id": pipeline_id,
        "report_sent": True,
        "summary": aggregate,
    }


# ─────────────────────────── Pipeline Builders ─────────────────────────

def build_etl_pipeline(source: str, destination: str = "warehouse") -> Any:
    """Build a single-source ETL pipeline using chain.

    Chain: extract → transform → load → validate
    Each task receives the output of the previous task as its first argument.

    Usage:
        workflow = build_etl_pipeline("mysql://orders")
        result = workflow.apply_async()
        print(result.get())
    """
    return chain(
        extract_data.s(source),
        transform_data.s(),
        load_data.s(destination),
        validate_data.s(),
    )


def run_multi_source_pipeline(
    sources: List[str],
    destination: str = "warehouse",
    pipeline_id: str = "pipeline-1",
) -> Any:
    """Run ETL for multiple sources in parallel, then aggregate.

    Pattern: chord(group(chains), callback)

    1. Each source runs as an independent chain (parallel)
    2. When ALL chains complete, aggregate_results runs (chord callback)
    3. Then send_pipeline_report runs (chained after chord)

    Usage:
        result = run_multi_source_pipeline(
            sources=["orders_db", "clickstream", "inventory"],
            pipeline_id="daily-etl"
        )
        result.get(timeout=60)
    """
    source_pipelines = group(
        build_etl_pipeline(source, destination) for source in sources
    )

    final_callback = chain(
        aggregate_results.s(),
        send_pipeline_report.s(pipeline_id=pipeline_id),
    )

    return chord(source_pipelines)(final_callback)


# ─────────────────────────── Report Generation ─────────────────────────

@app.task(name="tasks.data_pipeline.fetch_report_data", queue="pipeline")
def fetch_report_data(report_type: str, date_range: Dict[str, str]) -> Dict[str, Any]:
    """Fetch data for a specific report section."""
    time.sleep(random.uniform(0.3, 0.8))  # simulate DB query
    return {
        "report_type": report_type,
        "date_range": date_range,
        "rows": random.randint(100, 1000),
        "data": {"placeholder": True},
    }


@app.task(name="tasks.data_pipeline.generate_report", queue="pipeline")
def generate_report(sections: List[Dict], report_name: str) -> Dict[str, Any]:
    """Combine all report sections and generate final PDF/HTML."""
    logger.info(f"Generating {report_name} with {len(sections)} sections")
    time.sleep(0.5)
    return {
        "report_name": report_name,
        "sections_count": len(sections),
        "total_rows": sum(s.get("rows", 0) for s in sections),
        "format": "pdf",
        "file_path": f"/reports/{report_name}.pdf",
    }


def generate_monthly_report(
    year: int,
    month: int,
    report_types: List[str] = None,
) -> Any:
    """Generate a monthly report by fetching all sections in parallel.

    Usage:
        result = generate_monthly_report(2024, 6)
        print(result.get(timeout=30))
    """
    if report_types is None:
        report_types = ["sales", "inventory", "customers", "marketing"]

    date_range = {"start": f"{year}-{month:02d}-01", "end": f"{year}-{month:02d}-28"}
    report_name = f"report_{year}_{month:02d}"

    # Fetch all sections in parallel
    fetch_group = group(
        fetch_report_data.s(rt, date_range) for rt in report_types
    )

    # When all sections ready, generate the report
    return chord(fetch_group)(generate_report.s(report_name=report_name))


if __name__ == "__main__":
    print("Pipeline examples (requires running Celery worker):")
    print()
    print("# Single ETL pipeline:")
    print("workflow = build_etl_pipeline('orders_db')")
    print("result = workflow.apply_async()")
    print("print(result.get(timeout=30))")
    print()
    print("# Multi-source ETL:")
    print("result = run_multi_source_pipeline(['orders', 'inventory', 'customers'])")
    print("print(result.get(timeout=60))")
    print()
    print("# Monthly report:")
    print("result = generate_monthly_report(2024, 6)")
    print("print(result.get(timeout=30))")
