
"""
RH-BigData: Master ETL Orchestration Script
Executes the complete ETL pipeline in the correct order with comprehensive logging
"""

import sys
import json
import subprocess
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, Tuple, Optional
import time

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger


class ETLOrchestrator:
    """
    Master orchestrator for the complete ETL pipeline.
    Manages execution order, dependencies, error handling, and reporting.
    """

    def __init__(self):
        self.execution_id = self._generate_execution_id()
        self.logger = get_etl_logger(
            f'etl_orchestrator_{self.execution_id}',
            json_logs=True
        )

        # Execution statistics
        self.stats = {
            'execution_id': self.execution_id,
            'start_time': None,
            'end_time': None,
            'duration_seconds': 0,
            'total_stages': 0,
            'completed_stages': 0,
            'failed_stages': 0,
            'skipped_stages': 0,
            'stages': []
        }

        # Pipeline configuration
        self.base_path = Path(__file__).parent.parent
        self.python_exe = sys.executable

    def _generate_execution_id(self) -> str:
        """Generate unique execution ID."""
        return f"etl_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

    def _run_script(self, script_path: Path, stage_name: str,
                critical: bool = True,
                extra_args: list = None) -> Tuple[bool, str, float]:
        """
        Execute a Python script and capture results.

        Returns:
            Tuple of (success, output, duration).
        """
        self.logger.info(f"Starting stage: {stage_name}")
        self.logger.info(f"Script: {script_path}")

        start_time = time.time()
        success = False
        error_msg = ""
        duration = 0.0

        try:
            result = subprocess.run(
                [self.python_exe, str(script_path)] + (extra_args or []),
                capture_output=True,
                text=True,
                cwd=str(self.base_path),
                timeout=600
            )

            duration = time.time() - start_time

            if result.returncode == 0:
                self.logger.info(
                    f"Stage completed: {stage_name} ({duration:.2f}s)"
                )
                success = True
                error_msg = result.stdout
            else:
                error_msg = result.stderr or result.stdout
                self.logger.error(f"Stage failed: {stage_name}")
                self.logger.error(f"Error output: {error_msg[:500]}")
                success = False

                if critical:
                    self.logger.error(
                        "CRITICAL STAGE FAILED - Stopping pipeline"
                    )
                    self._log_stage_result(stage_name, False, duration)
                    raise RuntimeError(
                        f"Critical stage '{stage_name}' failed: "
                        f"{error_msg[:200]}"
                    )

            return success, error_msg, duration

        except subprocess.TimeoutExpired:
            duration = time.time() - start_time
            self.logger.error(
                f"Stage timeout: {stage_name} (exceeded 10 minutes)"
            )
            success = False
            error_msg = "Timeout after 10 minutes"

            if critical:
                self._log_stage_result(stage_name, False, duration)
                raise RuntimeError(
                    f"Critical stage '{stage_name}' timed out"
                )

            return success, error_msg, duration

        except RuntimeError:
            raise

        except Exception as e:
            duration = time.time() - start_time
            self.logger.error(
                f"Stage error: {stage_name} - {e}",
                exc_info=True
            )
            success = False
            error_msg = str(e)

            if critical:
                self._log_stage_result(stage_name, False, duration)
                raise RuntimeError(
                    f"Critical stage '{stage_name}' error: {e}"
                )

            return success, error_msg, duration

    def _log_stage_result(
        self,
        stage_name: str,
        success: bool,
        duration: float,
        records: Optional[int] = None
    ):
        """Log stage execution result."""
        stage_result = {
            'stage': stage_name,
            'status': 'success' if success else 'failed',
            'duration_seconds': round(duration, 2),
            'timestamp': datetime.now(timezone.utc).isoformat()
        }

        if records is not None:
            stage_result['records_processed'] = records

        self.stats['stages'].append(stage_result)

        if success:
            self.stats['completed_stages'] += 1
        else:
            self.stats['failed_stages'] += 1

    def run_extraction_stage(self) -> bool:
        """Stage 1: Extract all data from Odoo."""
        self.logger.info("=" * 80)
        self.logger.info("STAGE 1: ODOO DATA EXTRACTION")
        self.logger.info("=" * 80)

        extraction_scripts = [
            ('ingestion/export_employees.py', 'extract_employees', True),
            ('ingestion/export_skills.py', 'extract_skills', True),
            ('ingestion/export_leaves.py', 'extract_leaves', False),
            ('ingestion/export_attendance.py', 'extract_attendance', False),
            ('ingestion/export_contracts.py', 'extract_contracts', False),
        ]

        all_success = True

        for script, name, critical in extraction_scripts:
            script_path = self.base_path / script

            if not script_path.exists():
                self.logger.warning(f"Script not found: {script}")
                self._log_stage_result(name, False, 0)
                self.stats['total_stages'] += 1

                if critical:
                    raise RuntimeError(
                        f"Critical extraction script not found: {script}"
                    )

                all_success = False
                continue

            self.stats['total_stages'] += 1

            success, output, duration = self._run_script(
                script_path,
                name,
                critical
            )

            if success:
                self._log_stage_result(name, success, duration)
            elif not critical:
                self._log_stage_result(name, success, duration)

            if not success:
                all_success = False
                if not critical:
                    self.logger.warning(
                        f"Non-critical stage failed: {name} - "
                        "continuing pipeline"
                    )

        return all_success

    def run_cleaning_stage(self) -> bool:
        """Stage 2: Clean and validate extracted data."""
        self.logger.info("=" * 80)
        self.logger.info("STAGE 2: DATA CLEANING & VALIDATION")
        self.logger.info("=" * 80)

        cleaning_scripts = [
            ('ingestion/clean_employees.py', 'clean_employees', True),
            ('ingestion/clean_skills.py', 'clean_skills', True),
            ('ingestion/clean_leaves.py', 'clean_leaves', False),
            ('ingestion/clean_attendance.py', 'clean_attendance', False),
            ('ingestion/clean_contracts.py', 'clean_contracts', False),
        ]

        all_success = True

        for script, name, critical in cleaning_scripts:
            script_path = self.base_path / script

            if not script_path.exists():
                self.logger.warning(f"Script not found: {script}")
                self._log_stage_result(name, False, 0)
                self.stats['total_stages'] += 1

                if critical:
                    raise RuntimeError(
                        f"Critical cleaning script not found: {script}"
                    )

                all_success = False
                continue

            self.stats['total_stages'] += 1

            success, output, duration = self._run_script(
                script_path,
                name,
                critical
            )

            if success:
                self._log_stage_result(name, success, duration)
            elif not critical:
                self._log_stage_result(name, success, duration)

            if not success:
                all_success = False
                if not critical:
                    self.logger.warning(
                        f"Non-critical stage failed: {name} - "
                        "continuing pipeline"
                    )

        return all_success

    def run_analytics_stage(self) -> bool:
        """Stage 3: Run PySpark analytics and generate KPIs."""
        self.logger.info("=" * 80)
        self.logger.info("STAGE 3: PYSPARK ANALYTICS & KPIs")
        self.logger.info("=" * 80)

        analytics_script = (
            self.base_path / 'spark' / 'advanced_hr_analytics.py'
        )

        if not analytics_script.exists():
            self.logger.error(
                f"Analytics script not found: {analytics_script}"
            )
            self._log_stage_result('pyspark_analytics', False, 0)
            self.stats['total_stages'] += 1
            raise RuntimeError("Critical analytics script not found")

        self.stats['total_stages'] += 1

        success, output, duration = self._run_script(
            analytics_script,
            'pyspark_analytics',
            critical=True
        )

        if success:
            self._log_stage_result(
                'pyspark_analytics',
                success,
                duration
            )

        return success

    def run_warehouse_load_stage(self) -> bool:
        """Stage 4: Load data into PostgreSQL Data Warehouse."""
        self.logger.info("=" * 80)
        self.logger.info("STAGE 4: DATA WAREHOUSE LOADING")
        self.logger.info("=" * 80)

        warehouse_script = (
            self.base_path / 'warehouse' / 'load_employees.py'
        )

        if not warehouse_script.exists():
            self.logger.error(
                f"Warehouse script not found: {warehouse_script}"
            )
            self._log_stage_result('warehouse_load', False, 0)
            self.stats['total_stages'] += 1
            raise RuntimeError("Critical warehouse script not found")

        self.stats['total_stages'] += 1

        success, output, duration = self._run_script(
            warehouse_script,
            'warehouse_load',
            critical=True
        )

        if success:
            self._log_stage_result(
                'warehouse_load',
                success,
                duration
            )

        return success

    def run_validation_stage(self) -> bool:
        """Stage 5: Validate Data Warehouse integrity."""
        self.logger.info("=" * 80)
        self.logger.info("STAGE 5: DATA WAREHOUSE VALIDATION")
        self.logger.info("=" * 80)

        validation_script = (
            self.base_path / 'warehouse' / 'validate_warehouse.py'
        )

        if not validation_script.exists():
            self.logger.warning(
                f"Validation script not found: {validation_script}"
            )
            self._log_stage_result('warehouse_validation', False, 0)
            self.stats['total_stages'] += 1
            return False

        self.stats['total_stages'] += 1

        success, output, duration = self._run_script(
            validation_script,
            'warehouse_validation',
            critical=False
        )

        self._log_stage_result(
            'warehouse_validation',
            success,
            duration
        )

        return success

    def run_elasticsearch_sync_stage(self) -> bool:
        """Stage 6: Synchronize PostgreSQL employees to Elasticsearch."""
        self.logger.info("=" * 80)
        self.logger.info("STAGE 6: ELASTICSEARCH SYNCHRONIZATION")
        self.logger.info("=" * 80)

        sync_script = (
            self.base_path
            / 'warehouse'
            / 'sync_employees_to_elasticsearch.py'
        )

        if not sync_script.exists():
            raise RuntimeError(
                f"Critical Elasticsearch sync script not found: "
                f"{sync_script}"
            )

        self.stats['total_stages'] += 1

        success, output, duration = self._run_script(
            sync_script,
            'elasticsearch_sync',
            critical=True,
            extra_args=['--apply']
)

        if success:
            self._log_stage_result(
                'elasticsearch_sync',
                True,
                duration
            )

        return success

    def generate_execution_report(
        self,
        pipeline_failed: bool = False
    ) -> Dict:
        """Generate comprehensive execution report."""
        self.logger.info("=" * 80)
        self.logger.info("GENERATING EXECUTION REPORT")
        self.logger.info("=" * 80)

        self.stats['end_time'] = datetime.now(
            timezone.utc
        ).isoformat()

        self.stats['duration_seconds'] = round(
            (
                datetime.fromisoformat(self.stats['end_time'])
                - datetime.fromisoformat(self.stats['start_time'])
            ).total_seconds(),
            2
        )

        if self.stats['total_stages'] == 0:
            self.stats['overall_status'] = 'FAILED'
        elif self.stats['failed_stages'] == 0:
            self.stats['overall_status'] = 'SUCCESS'
        elif pipeline_failed:
            self.stats['overall_status'] = 'FAILED'
        elif self.stats['completed_stages'] >= 4:
            self.stats['overall_status'] = 'PARTIAL_SUCCESS'
        else:
            self.stats['overall_status'] = 'FAILED'

        report_path = (
            self.base_path
            / 'logs'
            / f'execution_report_{self.execution_id}.json'
        )

        with open(report_path, 'w', encoding='utf-8') as f:
            json.dump(
                self.stats,
                f,
                indent=4,
                ensure_ascii=False
            )

        self.logger.info(f"Execution report saved: {report_path}")

        return self.stats

    def print_summary(self):
        """Print execution summary."""
        self.logger.info("=" * 80)
        self.logger.info("ETL PIPELINE EXECUTION SUMMARY")
        self.logger.info("=" * 80)
        self.logger.info(
            f"Execution ID: {self.stats['execution_id']}"
        )
        self.logger.info(
            f"Overall Status: {self.stats['overall_status']}"
        )
        self.logger.info(
            f"Duration: {self.stats['duration_seconds']}s"
        )
        self.logger.info(
            f"Total Stages: {self.stats['total_stages']}"
        )
        self.logger.info(
            f"Completed: {self.stats['completed_stages']}"
        )
        self.logger.info(
            f"Failed: {self.stats['failed_stages']}"
        )
        self.logger.info(
            f"Skipped: {self.stats['skipped_stages']}"
        )
        self.logger.info("=" * 80)

        self.logger.info("\nStage Details:")

        for stage in self.stats['stages']:
            status_icon = (
                "[OK]" if stage['status'] == 'success' else "[FAIL]"
            )

            self.logger.info(
                f"{status_icon} {stage['stage']}: "
                f"{stage['status']} "
                f"({stage['duration_seconds']}s)"
            )

        self.logger.info("=" * 80)

    def run_full_pipeline(self) -> int:
        """Execute the complete ETL pipeline. Return 0 on success."""
        self.logger.info("=" * 80)
        self.logger.info("RH-BIGDATA: MASTER ETL ORCHESTRATION")
        self.logger.info("=" * 80)
        self.logger.info(f"Execution ID: {self.execution_id}")
        self.logger.info(f"Start Time: {datetime.now().isoformat()}")
        self.logger.info("=" * 80)

        self.stats['start_time'] = datetime.now(
            timezone.utc
        ).isoformat()

        self.stats['total_stages'] = 0
        pipeline_failed = False

        try:
            # Stage 1: Extraction
            extraction_success = self.run_extraction_stage()

            if not extraction_success:
                self.logger.warning(
                    "Extraction stage had non-critical failures"
                )

            # Stage 2: Cleaning
            cleaning_success = self.run_cleaning_stage()

            if not cleaning_success:
                self.logger.warning(
                    "Cleaning stage had non-critical failures"
                )

            # Stage 3: PySpark Analytics
            self.run_analytics_stage()

            # Stage 4: PostgreSQL Warehouse Load
            self.run_warehouse_load_stage()

            # Stage 5: Warehouse Validation
            validation_success = self.run_validation_stage()

            if not validation_success:
                self.logger.warning(
                    "Validation stage failed - non-critical"
                )

            # Stage 6: Elasticsearch Synchronization
            self.run_elasticsearch_sync_stage()

        except RuntimeError as e:
            self.logger.error(f"Pipeline aborted: {e}")
            pipeline_failed = True

        except Exception as e:
            self.logger.error(
                f"Unexpected pipeline error: {e}",
                exc_info=True
            )
            pipeline_failed = True

        # Always generate report
        self.generate_execution_report(
            pipeline_failed=pipeline_failed
        )

        self.print_summary()

        self.logger.info("=" * 80)

        if self.stats['overall_status'] == 'SUCCESS':
            self.logger.info(
                "[SUCCESS] ETL PIPELINE COMPLETED SUCCESSFULLY"
            )
        elif self.stats['overall_status'] == 'PARTIAL_SUCCESS':
            self.logger.info(
                "[PARTIAL SUCCESS] ETL PIPELINE COMPLETED WITH WARNINGS"
            )
        else:
            self.logger.error("[FAILED] ETL PIPELINE FAILED")

        self.logger.info("=" * 80)

        if self.stats['overall_status'] == 'SUCCESS':
            return 0

        return 1


def main():
    """Main entry point."""
    orchestrator = ETLOrchestrator()
    exit_code = orchestrator.run_full_pipeline()
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
