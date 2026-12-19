"""
RH-BigData ETL Centralized Logging Module
Provides consistent logging configuration for all ETL scripts
Supports both human-readable logs and structured JSON logs for ELK Stack
"""

import logging
import sys
import json
from pathlib import Path
from datetime import datetime, timedelta
import re
import threading


class ETLLogger:
    """
    Centralized logging configuration for RH-BigData ETL pipeline
    
    Features:
    - Logs to both file and console
    - Automatic log file rotation with timestamps
    - Sensitive data filtering (passwords, credentials)
    - 30-day retention policy
    - Structured JSON logs for ELK Stack integration
    """
    
    # Thread-local storage for execution context
    _local = threading.local()
    
    def __init__(self, script_name, log_level=logging.INFO, json_logs=False):
        """
        Initialize ETL logger for a specific script
        
        Args:
            script_name: Name of the script (e.g., 'export_employees')
            log_level: Logging level (default: INFO)
            json_logs: Enable JSON structured logs for ELK (default: False)
        """
        self.script_name = script_name
        self.log_level = log_level
        self.json_logs = json_logs
        
        # Create logs directory if it doesn't exist
        self.log_dir = Path("logs")
        self.log_dir.mkdir(parents=True, exist_ok=True)
        
        # Generate log filenames with timestamp
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.log_file = self.log_dir / f"etl_{timestamp}.log"
        
        # JSON log file for ELK ingestion
        if json_logs:
            self.json_log_file = self.log_dir / f"etl_{timestamp}.json"
        else:
            self.json_log_file = None
        
        # Initialize logger
        self.logger = self._setup_logger()
        
        # Cleanup old logs
        self._cleanup_old_logs()
    
    @classmethod
    def set_execution_id(cls, execution_id: str):
        """Set execution ID for current thread context"""
        cls._local.execution_id = execution_id
    
    @classmethod
    def get_execution_id(cls) -> str:
        """Get execution ID from current thread context"""
        return getattr(cls._local, 'execution_id', None)
    
    def _setup_logger(self):
        """Configure logging with file and console handlers"""
        
        # Create logger
        logger = logging.getLogger(self.script_name)
        logger.setLevel(self.log_level)
        
        # Remove existing handlers to avoid duplicates
        logger.handlers.clear()
        
        # Create formatters
        file_formatter = logging.Formatter(
            '%(asctime)s | %(name)-20s | %(levelname)-8s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        
        console_formatter = logging.Formatter(
            '%(levelname)-8s | %(message)s'
        )
        
        # File handler - detailed logs
        file_handler = logging.FileHandler(
            self.log_file,
            mode='a',
            encoding='utf-8'
        )
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(file_formatter)
        file_handler.addFilter(SensitiveDataFilter())
        
        # Console handler - user-friendly output
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.INFO)
        console_handler.setFormatter(console_formatter)
        console_handler.addFilter(SensitiveDataFilter())
        
        # Add handlers
        logger.addHandler(file_handler)
        logger.addHandler(console_handler)
        
        # JSON handler for ELK integration (optional)
        if self.json_logs and self.json_log_file:
            json_handler = logging.FileHandler(
                self.json_log_file,
                mode='a',
                encoding='utf-8'
            )
            json_handler.setLevel(logging.INFO)
            json_handler.setFormatter(JSONFormatter(self.script_name))
            json_handler.addFilter(SensitiveDataFilter())
            logger.addHandler(json_handler)
        
        return logger
    
    def _cleanup_old_logs(self, retention_days=30):
        """
        Remove log files older than retention_days
        
        Args:
            retention_days: Number of days to keep logs (default: 30)
        """
        try:
            cutoff_date = datetime.now() - timedelta(days=retention_days)
            
            # Only process files in logs directory with etl_*.log pattern
            log_files = list(self.log_dir.glob("etl_*.log"))
            
            deleted_count = 0
            for log_file in log_files:
                # Extract timestamp from filename (etl_YYYYMMDD_HHMMSS.log)
                match = re.match(r'etl_(\d{8})_\d{6}\.log', log_file.name)
                if match:
                    date_str = match.group(1)
                    try:
                        file_date = datetime.strptime(date_str, "%Y%m%d")
                        
                        if file_date < cutoff_date:
                            log_file.unlink()
                            deleted_count += 1
                    except (ValueError, OSError):
                        # Skip files with invalid date format or permission issues
                        continue
            
            if deleted_count > 0:
                self.logger.debug(f"Cleaned up {deleted_count} old log file(s)")
        
        except Exception as e:
            # Log cleanup failures should not stop ETL execution
            self.logger.warning(f"Log cleanup failed: {e}")
    
    def get_logger(self):
        """Return the configured logger instance"""
        return self.logger
    
    def info(self, message):
        """Log info message"""
        self.logger.info(message)
    
    def warning(self, message):
        """Log warning message"""
        self.logger.warning(message)
    
    def error(self, message, exc_info=False):
        """Log error message with optional exception details"""
        self.logger.error(message, exc_info=exc_info)
    
    def debug(self, message):
        """Log debug message"""
        self.logger.debug(message)


class JSONFormatter(logging.Formatter):
    """
    JSON formatter for structured logs compatible with ELK Stack
    """
    
    def __init__(self, component_name):
        super().__init__()
        self.component_name = component_name
    
    def format(self, record):
        """Format log record as JSON"""
        log_data = {
            '@timestamp': datetime.utcnow().isoformat() + 'Z',
            'log_level': record.levelname,
            'component': self.component_name,
            'message': record.getMessage(),
            'logger_name': record.name,
            'thread': record.thread,
            'thread_name': record.threadName,
        }
        
        # Add execution_id if available
        execution_id = ETLLogger.get_execution_id()
        if execution_id:
            log_data['execution_id'] = execution_id
        
        # Add exception info if present
        if record.exc_info:
            log_data['exception'] = self.formatException(record.exc_info)
        
        # Add extra fields if present
        if hasattr(record, 'stage'):
            log_data['stage'] = record.stage
        if hasattr(record, 'status'):
            log_data['status'] = record.status
        if hasattr(record, 'duration_seconds'):
            log_data['duration_seconds'] = record.duration_seconds
        if hasattr(record, 'records_processed'):
            log_data['records_processed'] = record.records_processed
        
        return json.dumps(log_data, ensure_ascii=False)


class SensitiveDataFilter(logging.Filter):
    """
    Filter to prevent sensitive data from being logged
    Redacts passwords, credentials, and other secrets
    """
    
    # Patterns to detect and redact sensitive data
    SENSITIVE_PATTERNS = [
        # Password in various formats
        (re.compile(r'password["\']?\s*[:=]\s*["\']?([^"\'\s,}]+)', re.IGNORECASE), 'password=***'),
        (re.compile(r'pwd["\']?\s*[:=]\s*["\']?([^"\'\s,}]+)', re.IGNORECASE), 'pwd=***'),
        
        # Odoo/database credentials
        (re.compile(r'ODOO_PASSWORD["\']?\s*[:=]\s*["\']?([^"\'\s,}]+)', re.IGNORECASE), 'ODOO_PASSWORD=***'),
        (re.compile(r'DB_PASSWORD["\']?\s*[:=]\s*["\']?([^"\'\s,}]+)', re.IGNORECASE), 'DB_PASSWORD=***'),
        
        # API keys and tokens
        (re.compile(r'api[_-]?key["\']?\s*[:=]\s*["\']?([^"\'\s,}]+)', re.IGNORECASE), 'api_key=***'),
        (re.compile(r'token["\']?\s*[:=]\s*["\']?([^"\'\s,}]+)', re.IGNORECASE), 'token=***'),
        
        # Connection strings with passwords
        (re.compile(r'(postgresql://[^:]+:)([^@]+)(@)', re.IGNORECASE), r'\1***\3'),
        (re.compile(r'(mysql://[^:]+:)([^@]+)(@)', re.IGNORECASE), r'\1***\3'),
    ]
    
    def filter(self, record):
        """
        Filter log record to redact sensitive information
        
        Args:
            record: LogRecord to filter
            
        Returns:
            bool: Always True (don't block the record, just modify it)
        """
        # Redact sensitive data from message
        if hasattr(record, 'msg') and isinstance(record.msg, str):
            for pattern, replacement in self.SENSITIVE_PATTERNS:
                record.msg = pattern.sub(replacement, record.msg)
        
        # Redact from args if present
        if hasattr(record, 'args') and record.args:
            try:
                cleaned_args = []
                for arg in record.args:
                    if isinstance(arg, str):
                        cleaned_arg = arg
                        for pattern, replacement in self.SENSITIVE_PATTERNS:
                            cleaned_arg = pattern.sub(replacement, cleaned_arg)
                        cleaned_args.append(cleaned_arg)
                    else:
                        cleaned_args.append(arg)
                record.args = tuple(cleaned_args)
            except (TypeError, AttributeError):
                # If args can't be modified, leave as is
                pass
        
        return True


def get_etl_logger(script_name, log_level=logging.INFO, json_logs=False):
    """
    Convenience function to get a configured ETL logger
    
    Args:
        script_name: Name of the script requesting the logger
        log_level: Logging level (default: INFO)
        json_logs: Enable JSON structured logs for ELK (default: False)
    
    Returns:
        logging.Logger: Configured logger instance
    
    Example:
        from automation.etl_logger import get_etl_logger
        
        logger = get_etl_logger('export_employees')
        logger.info('Starting employee extraction')
        logger.warning('Low data coverage')
        logger.error('Connection failed', exc_info=True)
        
        # With JSON logs for ELK
        logger = get_etl_logger('export_employees', json_logs=True)
    """
    etl_logger = ETLLogger(script_name, log_level, json_logs)
    return etl_logger.get_logger()


if __name__ == "__main__":
    """Test the logging configuration"""
    print("Testing ETL Logger Configuration")
    print("=" * 60)
    
    # Create test logger
    logger = get_etl_logger('test_logger')
    
    # Test different log levels
    logger.info("This is an INFO message")
    logger.warning("This is a WARNING message")
    logger.error("This is an ERROR message")
    logger.debug("This is a DEBUG message (should not appear in console)")
    
    # Test sensitive data filtering
    logger.info("Testing sensitive data filter:")
    logger.info("Connecting with password=secret123")
    logger.info("ODOO_PASSWORD=mypassword")
    logger.info("DB_PASSWORD=dbpass123")
    logger.info("Connection string: postgresql://user:secretpass@localhost:5432/db")
    
    print("\n" + "=" * 60)
    print("Log file created in: logs/")
    print("Check the log file to verify sensitive data was redacted")
