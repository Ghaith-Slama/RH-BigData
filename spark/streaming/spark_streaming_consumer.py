"""
RH-BigData: Spark Structured Streaming Consumer
Kafka (rh-events) → Spark Structured Streaming → MongoDB + Redis
"""

import sys
import os
from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('spark_streaming_consumer')

# PySpark imports
try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import (
        col, from_json, to_timestamp, lit, current_timestamp,
        when, coalesce, expr
    )
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType,
        TimestampType, BooleanType, LongType
    )
except ImportError:
    logger.error("PySpark not installed")
    sys.exit(1)

# MongoDB and Redis imports
try:
    from pymongo import MongoClient, errors as mongo_errors
    import redis
except ImportError:
    logger.error("pymongo or redis not installed")
    sys.exit(1)

# Load environment variables
load_dotenv()


class SparkStreamingConsumer:
    """
    Spark Structured Streaming consumer for HR events
    Reads from Kafka, transforms, writes to MongoDB and Redis
    """
    
    def __init__(self):
        self.spark = None
        self.mongo_client = None
        self.redis_client = None
        
        # Configuration from environment
        self.kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC_RH_EVENTS', 'rh-events')
        
        self.mongo_host = os.getenv('MONGO_HOST', 'localhost')
        self.mongo_port = int(os.getenv('MONGO_PORT', 27017))
        self.mongo_user = os.getenv('MONGO_ROOT_USER', 'admin')
        self.mongo_password = os.getenv('MONGO_ROOT_PASSWORD', 'mongodb_rh_2026')
        self.mongo_database = os.getenv('MONGO_DATABASE', 'rh_events')
        self.mongo_collection = 'processed_hr_events'
        
        self.redis_host = os.getenv('REDIS_HOST', 'localhost')
        self.redis_port = int(os.getenv('REDIS_PORT', 6379))
        self.redis_password = os.getenv('REDIS_PASSWORD', 'redis_rh_2026')
        self.redis_db = int(os.getenv('REDIS_DB', 0))
        
        # Checkpoint location
        self.checkpoint_location = str(Path(__file__).parent.parent.parent / 'streaming' / 'checkpoints' / 'spark_streaming')
        
        logger.info("=" * 80)
        logger.info("SPARK STRUCTURED STREAMING CONSUMER - Initializing")
        logger.info("=" * 80)
    
    def define_event_schema(self) -> StructType:
        """Define explicit schema for Kafka JSON events"""
        event_data_schema = StructType([
            StructField("name", StringType(), True),
            StructField("department_id", IntegerType(), True),
            StructField("department_name", StringType(), True),
            StructField("job_title", StringType(), True),
            StructField("work_email", StringType(), True),
            StructField("work_phone", StringType(), True),
            StructField("odoo_create_date", StringType(), True),
            StructField("odoo_write_date", StringType(), True),
            StructField("_is_simulation", BooleanType(), True)
        ])
        
        event_schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("event_type", StringType(), False),
            StructField("event_timestamp", StringType(), False),
            StructField("event_source", StringType(), False),
            StructField("employee_id", IntegerType(), False),
            StructField("event_data", event_data_schema, True),
            StructField("schema_version", StringType(), True)
        ])
        
        return event_schema
    
    def initialize_spark(self):
        """Initialize Spark Session with Kafka connector"""
        logger.info("Initializing Spark Session...")
        
        try:
            # Windows workaround: Set HADOOP_HOME before Spark initialization
            # Point to the existing hadoop directory with winutils.exe
            import os
            os.environ['HADOOP_HOME'] = 'C:\\hadoop'
            os.environ['hadoop.home.dir'] = 'C:\\hadoop'
            
            # For Spark 3.4.1 with Scala 2.12 - Load Kafka connector via Maven
            kafka_package = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1"
            
            logger.info("Loading Kafka connector via Maven (first run may take 2-3 minutes)...")
            
            # Windows workaround: use RawLocalFileSystem to avoid Hadoop native library issues
            # This is production-safe for local Spark execution on Windows
            self.spark = SparkSession.builder \
                .appName("RH-BigData-Streaming-Consumer") \
                .master("local[*]") \
                .config("spark.jars.packages", kafka_package) \
                .config("spark.jars.repositories", "https://repo1.maven.org/maven2/") \
                .config("spark.sql.streaming.checkpointLocation", self.checkpoint_location) \
                .config("spark.driver.memory", "2g") \
                .config("spark.executor.memory", "2g") \
                .config("spark.sql.adaptive.enabled", "true") \
                .config("spark.sql.shuffle.partitions", "10") \
                .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
                .config("spark.hadoop.fs.permissions.umask-mode", "000") \
                .config("spark.sql.warehouse.dir", "file:///C:/Users/user/Desktop/RH-BigData/streaming/spark-warehouse") \
                .getOrCreate()
            
            self.spark.sparkContext.setLogLevel("WARN")
            
            logger.info(f"✓ Spark Session initialized (version {self.spark.version})")
            logger.info(f"  Checkpoint location: {self.checkpoint_location}")
            
            return True
        
        except Exception as e:
            logger.error(f"Failed to initialize Spark: {e}", exc_info=True)
            return False
    
    def initialize_mongodb(self):
        """Initialize MongoDB connection"""
        logger.info(f"Connecting to MongoDB: {self.mongo_host}:{self.mongo_port}")
        
        try:
            self.mongo_client = MongoClient(
                host=self.mongo_host,
                port=self.mongo_port,
                username=self.mongo_user,
                password=self.mongo_password,
                serverSelectionTimeoutMS=5000
            )
            
            # Test connection
            self.mongo_client.admin.command('ping')
            
            # Get database and collection
            db = self.mongo_client[self.mongo_database]
            collection = db[self.mongo_collection]
            
            # Create unique index on event_id for idempotence
            collection.create_index("event_id", unique=True)
            
            logger.info(f"✓ MongoDB connected")
            logger.info(f"  Database: {self.mongo_database}")
            logger.info(f"  Collection: {self.mongo_collection}")
            
            return True
        
        except Exception as e:
            logger.error(f"Failed to connect to MongoDB: {e}", exc_info=True)
            return False
    
    def initialize_redis(self):
        """Initialize Redis connection"""
        logger.info(f"Connecting to Redis: {self.redis_host}:{self.redis_port}")
        
        try:
            self.redis_client = redis.Redis(
                host=self.redis_host,
                port=self.redis_port,
                password=self.redis_password,
                db=self.redis_db,
                decode_responses=True,
                socket_timeout=5
            )
            
            # Test connection
            self.redis_client.ping()
            
            logger.info("✓ Redis connected")
            
            return True
        
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}", exc_info=True)
            return False
    
    def read_kafka_stream(self):
        """Read streaming data from Kafka"""
        logger.info(f"Reading from Kafka topic: {self.kafka_topic}")
        
        try:
            df_raw = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", self.kafka_bootstrap) \
                .option("subscribe", self.kafka_topic) \
                .option("startingOffsets", "earliest") \
                .option("failOnDataLoss", "false") \
                .load()
            
            logger.info("✓ Kafka stream initialized")
            
            return df_raw
        
        except Exception as e:
            logger.error(f"Failed to read Kafka stream: {e}", exc_info=True)
            return None
    
    def transform_events(self, df_raw):
        """Transform and validate Kafka events"""
        logger.info("Setting up transformations...")
        
        event_schema = self.define_event_schema()
        
        # Parse JSON from Kafka value
        df_parsed = df_raw \
            .selectExpr("CAST(key AS STRING) as kafka_key", "CAST(value AS STRING) as json_value", "timestamp as kafka_timestamp") \
            .select(
                col("kafka_key"),
                col("kafka_timestamp"),
                from_json(col("json_value"), event_schema).alias("event")
            )
        
        # Flatten event structure and add processing metadata
        df_transformed = df_parsed.select(
            col("event.event_id").alias("event_id"),
            col("event.event_type").alias("event_type"),
            to_timestamp(col("event.event_timestamp")).alias("event_timestamp"),
            col("event.event_source").alias("event_source"),
            col("event.employee_id").alias("employee_id"),
            col("event.event_data.name").alias("employee_name"),
            col("event.event_data.department_id").alias("department_id"),
            col("event.event_data.department_name").alias("department_name"),
            col("event.event_data.job_title").alias("job_title"),
            col("event.event_data.work_email").alias("work_email"),
            col("event.event_data.work_phone").alias("work_phone"),
            col("event.event_data.odoo_create_date").alias("odoo_create_date"),
            col("event.event_data.odoo_write_date").alias("odoo_write_date"),
            coalesce(col("event.event_data._is_simulation"), lit(False)).alias("is_simulation"),
            col("event.schema_version").alias("schema_version"),
            current_timestamp().alias("processing_timestamp"),
            lit("SUCCESS").alias("processing_status"),
            col("kafka_key"),
            col("kafka_timestamp")
        )
        
        # Validate required fields
        df_validated = df_transformed.filter(
            col("event_id").isNotNull() &
            col("event_type").isNotNull() &
            col("employee_id").isNotNull()
        )
        
        logger.info("✓ Transformations configured")
        
        return df_validated
    
    def write_to_mongodb_batch(self, batch_df, batch_id):
        """
        Write micro-batch to MongoDB (foreachBatch function)
        
        Args:
            batch_df: DataFrame for current micro-batch
            batch_id: Unique batch identifier
        """
        try:
            # Convert to Pandas for MongoDB insertion
            pandas_df = batch_df.toPandas()
            
            if pandas_df.empty:
                logger.info(f"[Batch {batch_id}] No events to process")
                return
            
            logger.info(f"[Batch {batch_id}] Processing {len(pandas_df)} events")
            
            # Get MongoDB collection
            db = self.mongo_client[self.mongo_database]
            collection = db[self.mongo_collection]
            
            # Convert DataFrame to dict records
            records = pandas_df.to_dict('records')
            
            # Convert Timestamp objects to datetime
            for record in records:
                for key, value in record.items():
                    if hasattr(value, 'to_pydatetime'):
                        record[key] = value.to_pydatetime()
            
            # Insert with idempotence (upsert by event_id)
            inserted_count = 0
            updated_count = 0
            skipped_count = 0
            
            for record in records:
                try:
                    result = collection.update_one(
                        {'event_id': record['event_id']},
                        {'$set': record},
                        upsert=True
                    )
                    
                    if result.upserted_id:
                        inserted_count += 1
                    elif result.modified_count > 0:
                        updated_count += 1
                    else:
                        skipped_count += 1
                    
                    # Update Redis KPIs for each event
                    self.update_redis_kpis(record)
                
                except mongo_errors.DuplicateKeyError:
                    skipped_count += 1
                    logger.debug(f"Duplicate event_id: {record['event_id']}")
            
            logger.info(
                f"[Batch {batch_id}] MongoDB write complete: "
                f"{inserted_count} inserted, {updated_count} updated, {skipped_count} skipped"
            )
        
        except Exception as e:
            logger.error(f"[Batch {batch_id}] Failed to write to MongoDB: {e}", exc_info=True)
    
    def update_redis_kpis(self, event_record):
        """
        Update Redis KPIs for each event
        
        Args:
            event_record: Dictionary with event data
        """
        try:
            event_type = event_record.get('event_type')
            is_simulation = event_record.get('is_simulation', False)
            event_timestamp = event_record.get('event_timestamp')
            
            # Separate simulation events from real events
            if is_simulation:
                # Simulation KPIs (for testing)
                self.redis_client.incr('rh:kpi:simulation:events_processed')
                
                if event_type == 'EMPLOYEE_CREATED':
                    self.redis_client.incr('rh:kpi:simulation:employee_created')
                elif event_type == 'EMPLOYEE_UPDATED':
                    self.redis_client.incr('rh:kpi:simulation:employee_updated')
            else:
                # Real-time KPIs (production)
                self.redis_client.incr('rh:kpi:realtime:events_processed')
                
                if event_type == 'EMPLOYEE_CREATED':
                    self.redis_client.incr('rh:kpi:realtime:employee_created')
                elif event_type == 'EMPLOYEE_UPDATED':
                    self.redis_client.incr('rh:kpi:realtime:employee_updated')
                
                # Update last event timestamp
                if event_timestamp:
                    timestamp_str = str(event_timestamp)
                    self.redis_client.set('rh:kpi:realtime:last_event_timestamp', timestamp_str)
        
        except Exception as e:
            logger.warning(f"Failed to update Redis KPIs: {e}")
    
    def start_streaming(self):
        """Start Spark Structured Streaming pipeline"""
        logger.info("=" * 80)
        logger.info("STARTING SPARK STRUCTURED STREAMING PIPELINE")
        logger.info("=" * 80)
        
        # Initialize connections
        if not self.initialize_spark():
            logger.error("Cannot proceed without Spark")
            return False
        
        if not self.initialize_mongodb():
            logger.error("Cannot proceed without MongoDB")
            return False
        
        if not self.initialize_redis():
            logger.error("Cannot proceed without Redis")
            return False
        
        # Read Kafka stream
        df_raw = self.read_kafka_stream()
        if df_raw is None:
            logger.error("Failed to initialize Kafka stream")
            return False
        
        # Transform events
        df_transformed = self.transform_events(df_raw)
        
        # Write stream to MongoDB using foreachBatch
        logger.info("Starting streaming query...")
        logger.info(f"Output: MongoDB ({self.mongo_database}.{self.mongo_collection}) + Redis KPIs")
        logger.info("=" * 80)
        
        try:
            query = df_transformed \
                .writeStream \
                .foreachBatch(self.write_to_mongodb_batch) \
                .outputMode("append") \
                .option("checkpointLocation", self.checkpoint_location) \
                .trigger(processingTime='10 seconds') \
                .start()
            
            logger.info("✓ Streaming query started successfully")
            logger.info(f"  Query ID: {query.id}")
            logger.info(f"  Status: {query.status}")
            logger.info("\nPress Ctrl+C to stop...\n")
            
            # Wait for termination
            query.awaitTermination()
        
        except KeyboardInterrupt:
            logger.info("\n\nStopping streaming query...")
            query.stop()
            logger.info("✓ Streaming query stopped")
        
        except Exception as e:
            logger.error(f"Streaming query failed: {e}", exc_info=True)
            return False
        
        finally:
            self.cleanup()
        
        return True
    
    def cleanup(self):
        """Cleanup connections"""
        logger.info("Cleaning up connections...")
        
        if self.mongo_client:
            self.mongo_client.close()
            logger.info("✓ MongoDB connection closed")
        
        if self.redis_client:
            self.redis_client.close()
            logger.info("✓ Redis connection closed")
        
        if self.spark:
            self.spark.stop()
            logger.info("✓ Spark session stopped")


def main():
    consumer = SparkStreamingConsumer()
    
    try:
        success = consumer.start_streaming()
        sys.exit(0 if success else 1)
    
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
