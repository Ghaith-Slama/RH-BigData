"""
RH-BigData: Spark Structured Streaming Consumer (Docker Linux Container)
Kafka (rh-events) → Spark Structured Streaming → MongoDB + Redis

This version runs inside a Linux Docker container and uses:
- Docker internal DNS names (kafka, mongodb, redis)
- No Windows Hadoop dependencies
- Genuine Spark Structured Streaming with foreachBatch
"""

import sys
import os
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv('/app/.env')

# PySpark imports
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, lit, current_timestamp, coalesce
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, BooleanType
)

# MongoDB and Redis imports
from pymongo import MongoClient, errors as mongo_errors
import redis

# Logging
import logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(name)s | %(levelname)-8s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger('spark_streaming_consumer_docker')


class SparkStreamingConsumer:
    """
    Spark Structured Streaming consumer for HR events (Docker Linux version)
    """
    
    def __init__(self):
        self.spark = None
        self.mongo_client = None
        self.redis_client = None
        self.processed_event_ids = set()  # Track processed events for idempotence
        
        # Configuration from environment (Docker internal names)
        self.kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC_RH_EVENTS', 'rh-events')
        
        self.mongo_host = os.getenv('MONGO_HOST', 'mongodb')
        self.mongo_port = int(os.getenv('MONGO_PORT', 27017))
        self.mongo_user = os.getenv('MONGO_ROOT_USER', 'admin')
        self.mongo_password = os.getenv('MONGO_ROOT_PASSWORD', 'mongodb_rh_2026')
        self.mongo_database = os.getenv('MONGO_DATABASE', 'rh_events')
        self.mongo_collection = 'processed_hr_events'
        
        self.redis_host = os.getenv('REDIS_HOST', 'redis')
        self.redis_port = int(os.getenv('REDIS_PORT', 6379))
        self.redis_password = os.getenv('REDIS_PASSWORD', 'redis_rh_2026')
        self.redis_db = int(os.getenv('REDIS_DB', 0))
        
        # Checkpoint location (persistent Docker volume)
        self.checkpoint_location = '/app/streaming/checkpoints/spark_streaming_v2'
        
        logger.info("=" * 80)
        logger.info("SPARK STRUCTURED STREAMING CONSUMER - Docker Linux")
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
        """Initialize Spark Session with Kafka connector (Linux - no Hadoop issues)"""
        logger.info("Initializing Spark Session...")
        
        try:
            # Linux container - no Windows Hadoop issues!
            # Kafka connector already loaded via spark-submit --packages
            self.spark = SparkSession.builder \
                .appName("RH-BigData-Streaming-Consumer-Docker") \
                .getOrCreate()
            
            self.spark.sparkContext.setLogLevel("WARN")
            
            logger.info(f"✓ Spark Session initialized")
            logger.info(f"  Spark version: {self.spark.version}")
            logger.info(f"  Checkpoint: {self.checkpoint_location}")
            logger.info(f"  Kafka: {self.kafka_bootstrap}")
            logger.info(f"  Topic: {self.kafka_topic}")
            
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
            try:
                collection.create_index("event_id", unique=True)
                logger.info("✓ Created unique index on event_id")
            except Exception as e:
                # Index might already exist
                logger.info("✓ Index on event_id already exists")
            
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
        logger.info(f"Initializing Kafka stream...")
        
        try:
            df_raw = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", self.kafka_bootstrap) \
                .option("subscribe", self.kafka_topic) \
                .option("startingOffsets", "earliest") \
                .option("failOnDataLoss", "false") \
                .option("kafka.consumer.group.id", "rh-bigdata-spark-consumer-group") \
                .load()
            
            logger.info("✓ Kafka stream initialized")
            
            return df_raw
        
        except Exception as e:
            logger.error(f"Failed to read Kafka stream: {e}", exc_info=True)
            return None
    
    def transform_events(self, df_raw):
        """Transform and validate Kafka events"""
        logger.info("Setting up Spark transformations...")
        
        event_schema = self.define_event_schema()
        
        # Parse JSON from Kafka value
        df_parsed = df_raw \
            .selectExpr(
                "CAST(key AS STRING) as kafka_key",
                "CAST(value AS STRING) as json_value",
                "timestamp as kafka_timestamp",
                "partition as kafka_partition",
                "offset as kafka_offset"
            ) \
            .select(
                col("kafka_key"),
                col("kafka_timestamp"),
                col("kafka_partition"),
                col("kafka_offset"),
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
            col("kafka_timestamp"),
            col("kafka_partition"),
            col("kafka_offset")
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
        
        CRITICAL: This function implements idempotence at batch level
        - MongoDB: upsert by event_id (unique index)
        - Redis: only increment for NEW events (not updates)
        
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
            
            # Process each event with idempotence
            inserted_count = 0
            updated_count = 0
            skipped_count = 0
            
            for record in records:
                event_id = record['event_id']
                
                try:
                    # Check if event already exists (for Redis idempotence)
                    existing = collection.find_one({'event_id': event_id})
                    is_new_event = (existing is None)
                    
                    # Upsert to MongoDB (idempotent)
                    result = collection.update_one(
                        {'event_id': event_id},
                        {'$set': record},
                        upsert=True
                    )
                    
                    if result.upserted_id:
                        inserted_count += 1
                        # Only update Redis for NEW events
                        self.update_redis_kpis(record, is_new=True)
                    elif result.modified_count > 0:
                        updated_count += 1
                        # Don't double-count in Redis
                    else:
                        skipped_count += 1
                        # Already processed, no Redis update
                
                except mongo_errors.DuplicateKeyError:
                    skipped_count += 1
                    logger.debug(f"Duplicate event_id: {event_id}")
            
            logger.info(
                f"[Batch {batch_id}] Complete: "
                f"{inserted_count} inserted, "
                f"{updated_count} updated, "
                f"{skipped_count} skipped (duplicates)"
            )
        
        except Exception as e:
            logger.error(f"[Batch {batch_id}] Failed to write: {e}", exc_info=True)
    
    def update_redis_kpis(self, event_record, is_new: bool):
        """
        Update Redis KPIs for NEW events only (idempotence)
        
        Args:
            event_record: Dictionary with event data
            is_new: True if this is a new event (not reprocessed)
        """
        if not is_new:
            # Skip Redis update for reprocessed events
            return
        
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
        logger.info("Query name: rh-bigdata-spark-streaming-query")
        logger.info("=" * 80)
        
        try:
            query = df_transformed \
                .writeStream \
                .foreachBatch(self.write_to_mongodb_batch) \
                .outputMode("append") \
                .queryName("rh-bigdata-spark-streaming-query") \
                .option("checkpointLocation", self.checkpoint_location) \
                .trigger(processingTime='10 seconds') \
                .start()
            
            logger.info("✓ Streaming query started successfully")
            logger.info(f"  Query ID: {query.id}")
            logger.info(f"  Query Name: {query.name}")
            logger.info(f"  Status: {query.status}")
            logger.info("\nStreaming query running... (use docker stop to stop)\n")
            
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
