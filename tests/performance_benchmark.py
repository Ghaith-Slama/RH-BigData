"""
RH-BigData: Performance Benchmark Suite
Mesure précise des performances du pipeline streaming
"""

import sys
import os
import json
import time
import uuid
import statistics
from pathlib import Path
from datetime import datetime, timezone
from typing import List, Dict, Tuple
from dotenv import load_dotenv

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger
from pymongo import MongoClient
import redis
from kafka import KafkaProducer
from kafka.errors import KafkaError

load_dotenv()
logger = get_etl_logger('performance_benchmark')


class PerformanceBenchmark:
    """Suite complète de tests de performance"""
    
    def __init__(self):
        # Kafka configuration
        self.kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC_RH_EVENTS', 'rh-events')
        
        # MongoDB configuration
        self.mongo_host = os.getenv('MONGO_HOST', 'localhost')
        self.mongo_port = int(os.getenv('MONGO_PORT', 27017))
        self.mongo_user = os.getenv('MONGO_ROOT_USER', 'admin')
        self.mongo_password = os.getenv('MONGO_ROOT_PASSWORD', 'mongodb_rh_2026')
        self.mongo_database = os.getenv('MONGO_DATABASE', 'rh_events')
        self.mongo_collection = 'processed_hr_events'
        
        # Redis configuration
        self.redis_host = os.getenv('REDIS_HOST', 'localhost')
        self.redis_port = int(os.getenv('REDIS_PORT', 6379))
        self.redis_password = os.getenv('REDIS_PASSWORD', 'redis_rh_2026')
        self.redis_db = int(os.getenv('REDIS_DB', 0))
        
        # Clients
        self.kafka_producer = None
        self.mongo_client = None
        self.redis_client = None
        
        # Session unique pour isoler les événements de ce benchmark
        self.benchmark_session_id = f'bench_{int(time.time())}_{uuid.uuid4().hex[:8]}'
    
    def connect_all(self) -> bool:
        """Connexion à tous les services"""
        logger.info("=" * 80)
        logger.info("CONNEXION AUX SERVICES")
        logger.info("=" * 80)
        
        # Kafka
        try:
            logger.info(f"Kafka: {self.kafka_bootstrap}")
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=self.kafka_bootstrap,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: str(k).encode('utf-8') if k else None,
                acks='all',
                retries=3,
                request_timeout_ms=30000
            )
            logger.info("✓ Kafka connecté")
        except Exception as e:
            logger.error(f"✗ Erreur Kafka: {e}")
            return False
        
        # MongoDB
        try:
            logger.info(f"MongoDB: {self.mongo_host}:{self.mongo_port}")
            self.mongo_client = MongoClient(
                host=self.mongo_host,
                port=self.mongo_port,
                username=self.mongo_user,
                password=self.mongo_password,
                serverSelectionTimeoutMS=5000
            )
            self.mongo_client.admin.command('ping')
            logger.info("✓ MongoDB connecté")
        except Exception as e:
            logger.error(f"✗ Erreur MongoDB: {e}")
            return False
        
        # Redis
        try:
            logger.info(f"Redis: {self.redis_host}:{self.redis_port}")
            self.redis_client = redis.Redis(
                host=self.redis_host,
                port=self.redis_port,
                password=self.redis_password,
                db=self.redis_db,
                decode_responses=True,
                socket_timeout=5
            )
            self.redis_client.ping()
            logger.info("✓ Redis connecté")
        except Exception as e:
            logger.error(f"✗ Erreur Redis: {e}")
            return False
        
        return True
    
    def create_test_event(self, sequence: int) -> Tuple[str, Dict]:
        """Créer un événement de test avec timestamp et session ID"""
        event_id = str(uuid.uuid4())
        timestamp_creation = datetime.now(timezone.utc).isoformat()
        
        event = {
            'event_id': event_id,
            'event_type': 'EMPLOYEE_UPDATED',
            'event_timestamp': timestamp_creation,
            'event_source': 'performance_benchmark',
            'employee_id': 8000 + sequence,
            'event_data': {
                'name': f'Benchmark Test {sequence:04d}',
                'department_id': 800,
                'department_name': 'Performance Testing',
                'job_title': f'Test Position {sequence}',
                'work_email': f'bench{sequence}@test.local',
                'work_phone': None,
                'odoo_create_date': timestamp_creation,
                'odoo_write_date': timestamp_creation,
                '_is_simulation': True,
                '_benchmark_session_id': self.benchmark_session_id,
                '_benchmark_sequence': sequence,
                '_timestamp_created': timestamp_creation
            },
            'schema_version': '1.0.0'
        }
        
        return event_id, event
    
    def test_kafka_throughput(self, event_count: int = 100) -> Dict:
        """
        Test 1: Débit de production Kafka
        Mesure: événements/seconde
        """
        logger.info("\n" + "=" * 80)
        logger.info("TEST 1: DÉBIT DE PRODUCTION KAFKA")
        logger.info("=" * 80)
        logger.info(f"Événements à produire: {event_count}")
        logger.info(f"Session benchmark: {self.benchmark_session_id}")
        
        event_ids = []
        latencies = []
        
        start_time = time.time()
        
        for i in range(event_count):
            event_id, event = self.create_test_event(i + 1)
            event_ids.append(event_id)
            
            event_start = time.time()
            try:
                future = self.kafka_producer.send(
                    self.kafka_topic,
                    key=event['employee_id'],
                    value=event
                )
                future.get(timeout=10)
                latency_ms = (time.time() - event_start) * 1000
                latencies.append(latency_ms)
            except Exception as e:
                logger.error(f"Erreur événement {i+1}: {e}")
        
        self.kafka_producer.flush()
        
        end_time = time.time()
        total_duration = end_time - start_time
        throughput = event_count / total_duration if total_duration > 0 else 0
        
        results = {
            'event_count': event_count,
            'total_duration_sec': round(total_duration, 3),
            'throughput_events_per_sec': round(throughput, 2),
            'event_ids': event_ids
        }
        
        # Calculer statistiques de latence seulement si on a des données
        if latencies:
            results['latency_per_event_ms'] = {
                'min': round(min(latencies), 2),
                'max': round(max(latencies), 2),
                'mean': round(statistics.mean(latencies), 2),
                'median': round(statistics.median(latencies), 2),
                'stdev': round(statistics.stdev(latencies), 2) if len(latencies) > 1 else 0
            }
        else:
            results['latency_per_event_ms'] = None
        
        logger.info(f"\nRésultats:")
        logger.info(f"  Durée totale: {results['total_duration_sec']} sec")
        logger.info(f"  Débit: {results['throughput_events_per_sec']} événements/sec")
        
        if results['latency_per_event_ms']:
            logger.info(f"  Latence par événement:")
            logger.info(f"    - Min: {results['latency_per_event_ms']['min']} ms")
            logger.info(f"    - Max: {results['latency_per_event_ms']['max']} ms")
            logger.info(f"    - Moyenne: {results['latency_per_event_ms']['mean']} ms")
            logger.info(f"    - Médiane: {results['latency_per_event_ms']['median']} ms")
        
        return results
    
    def test_spark_processing_latency(self, event_ids: List[str], timeout: int = 120) -> Dict:
        """
        Test 2: Latence de traitement Spark
        Mesure: temps entre publication Kafka et disponibilité MongoDB
        """
        logger.info("\n" + "=" * 80)
        logger.info("TEST 2: LATENCE DE TRAITEMENT SPARK STREAMING")
        logger.info("=" * 80)
        logger.info(f"Événements à tracker: {len(event_ids)}")
        logger.info(f"Timeout: {timeout} sec")
        
        db = self.mongo_client[self.mongo_database]
        collection = db[self.mongo_collection]
        
        start_wait = time.time()
        found_events = {}
        
        logger.info("\nAttente du traitement par Spark...")
        
        while len(found_events) < len(event_ids):
            elapsed = time.time() - start_wait
            
            if elapsed > timeout:
                logger.warning(f"⚠ Timeout atteint: {len(found_events)}/{len(event_ids)} événements trouvés")
                break
            
            # Chercher les événements manquants
            missing_ids = [eid for eid in event_ids if eid not in found_events]
            
            for event_id in missing_ids:
                doc = collection.find_one({'event_id': event_id})
                if doc:
                    # Calculer la latence
                    created_ts = doc['event_data'].get('_timestamp_created')
                    processed_ts = doc.get('processing_timestamp')
                    
                    if created_ts and processed_ts:
                        # Convertir en timestamps
                        if isinstance(created_ts, str):
                            created_dt = datetime.fromisoformat(created_ts.replace('Z', '+00:00'))
                        else:
                            created_dt = created_ts
                        
                        if isinstance(processed_ts, str):
                            processed_dt = datetime.fromisoformat(processed_ts.replace('Z', '+00:00'))
                        else:
                            processed_dt = processed_ts
                        
                        latency_sec = (processed_dt - created_dt).total_seconds()
                        found_events[event_id] = {
                            'created_at': created_dt.isoformat(),
                            'processed_at': processed_dt.isoformat(),
                            'latency_sec': latency_sec
                        }
            
            if len(found_events) < len(event_ids):
                time.sleep(1)
        
        # Statistiques
        latencies = [e['latency_sec'] for e in found_events.values()]
        
        if latencies:
            # Calculer P95 et P99 correctement
            sorted_latencies = sorted(latencies)
            p95_value = None
            p99_value = None
            
            if len(latencies) >= 20:
                p95_index = int(len(latencies) * 0.95)
                p95_value = round(sorted_latencies[p95_index], 3)
            
            if len(latencies) >= 100:
                p99_index = int(len(latencies) * 0.99)
                p99_value = round(sorted_latencies[p99_index], 3)
            
            results = {
                'events_tracked': len(event_ids),
                'events_found': len(found_events),
                'events_missing': len(event_ids) - len(found_events),
                'total_wait_time_sec': round(time.time() - start_wait, 2),
                'end_to_end_latency_sec': {
                    'min': round(min(latencies), 3),
                    'max': round(max(latencies), 3),
                    'mean': round(statistics.mean(latencies), 3),
                    'median': round(statistics.median(latencies), 3),
                    'stdev': round(statistics.stdev(latencies), 3) if len(latencies) > 1 else 0,
                    'p95': p95_value,
                    'p99': p99_value
                }
            }
        else:
            results = {
                'events_tracked': len(event_ids),
                'events_found': 0,
                'events_missing': len(event_ids),
                'total_wait_time_sec': round(time.time() - start_wait, 2),
                'end_to_end_latency_sec': None
            }
        
        logger.info(f"\nRésultats:")
        logger.info(f"  Événements trouvés: {results['events_found']}/{results['events_tracked']}")
        logger.info(f"  Temps d'attente total: {results['total_wait_time_sec']} sec")
        
        if results['end_to_end_latency_sec']:
            lat = results['end_to_end_latency_sec']
            logger.info(f"  Latence end-to-end (Kafka → MongoDB):")
            logger.info(f"    - Min: {lat['min']} sec")
            logger.info(f"    - Max: {lat['max']} sec")
            logger.info(f"    - Moyenne: {lat['mean']} sec")
            logger.info(f"    - Médiane: {lat['median']} sec")
            if lat['p95']:
                logger.info(f"    - P95: {lat['p95']} sec")
            if lat['p99']:
                logger.info(f"    - P99: {lat['p99']} sec")
        
        return results
    
    def test_mongodb_performance(self, sample_size: int = 50) -> Dict:
        """
        Test 3: Performances MongoDB
        Mesure: temps d'écriture et lecture
        """
        logger.info("\n" + "=" * 80)
        logger.info("TEST 3: PERFORMANCES MONGODB")
        logger.info("=" * 80)
        
        db = self.mongo_client[self.mongo_database]
        collection = db[self.mongo_collection]
        
        # Test d'écriture
        logger.info(f"\nTest d'écriture ({sample_size} documents)...")
        write_latencies = []
        test_docs = []
        
        for i in range(sample_size):
            doc = {
                'event_id': f'perf_write_{uuid.uuid4()}',
                'event_type': 'PERFORMANCE_TEST',
                'event_timestamp': datetime.now(timezone.utc),
                'employee_id': 7000 + i,
                'test_sequence': i
            }
            test_docs.append(doc)
            
            start = time.time()
            collection.insert_one(doc)
            latency_ms = (time.time() - start) * 1000
            write_latencies.append(latency_ms)
        
        # Test de lecture
        logger.info(f"\nTest de lecture ({sample_size} documents)...")
        read_latencies = []
        
        for doc in test_docs:
            start = time.time()
            collection.find_one({'event_id': doc['event_id']})
            latency_ms = (time.time() - start) * 1000
            read_latencies.append(latency_ms)
        
        # Nettoyage
        collection.delete_many({'event_type': 'PERFORMANCE_TEST'})
        
        results = {
            'sample_size': sample_size,
            'write_latency_ms': {
                'min': round(min(write_latencies), 2),
                'max': round(max(write_latencies), 2),
                'mean': round(statistics.mean(write_latencies), 2),
                'median': round(statistics.median(write_latencies), 2)
            },
            'read_latency_ms': {
                'min': round(min(read_latencies), 2),
                'max': round(max(read_latencies), 2),
                'mean': round(statistics.mean(read_latencies), 2),
                'median': round(statistics.median(read_latencies), 2)
            },
            'write_throughput_ops_per_sec': round(sample_size / (sum(write_latencies) / 1000), 2),
            'read_throughput_ops_per_sec': round(sample_size / (sum(read_latencies) / 1000), 2)
        }
        
        logger.info(f"\nRésultats:")
        logger.info(f"  Écriture (latence moyenne): {results['write_latency_ms']['mean']} ms")
        logger.info(f"  Lecture (latence moyenne): {results['read_latency_ms']['mean']} ms")
        logger.info(f"  Débit écriture: {results['write_throughput_ops_per_sec']} ops/sec")
        logger.info(f"  Débit lecture: {results['read_throughput_ops_per_sec']} ops/sec")
        
        return results
    
    def test_redis_performance(self, operation_count: int = 1000) -> Dict:
        """
        Test 4: Performances Redis
        Mesure: temps d'écriture et lecture des KPIs
        """
        logger.info("\n" + "=" * 80)
        logger.info("TEST 4: PERFORMANCES REDIS")
        logger.info("=" * 80)
        
        # Test SET
        logger.info(f"\nTest SET ({operation_count} opérations)...")
        set_latencies = []
        
        for i in range(operation_count):
            key = f'perf:test:key_{i}'
            value = f'value_{i}'
            
            start = time.time()
            self.redis_client.set(key, value)
            latency_ms = (time.time() - start) * 1000
            set_latencies.append(latency_ms)
        
        # Test GET
        logger.info(f"\nTest GET ({operation_count} opérations)...")
        get_latencies = []
        
        for i in range(operation_count):
            key = f'perf:test:key_{i}'
            
            start = time.time()
            self.redis_client.get(key)
            latency_ms = (time.time() - start) * 1000
            get_latencies.append(latency_ms)
        
        # Test INCR
        logger.info(f"\nTest INCR ({operation_count} opérations)...")
        incr_latencies = []
        counter_key = 'perf:test:counter'
        
        for i in range(operation_count):
            start = time.time()
            self.redis_client.incr(counter_key)
            latency_ms = (time.time() - start) * 1000
            incr_latencies.append(latency_ms)
        
        # Nettoyage
        for i in range(operation_count):
            self.redis_client.delete(f'perf:test:key_{i}')
        self.redis_client.delete(counter_key)
        
        results = {
            'operation_count': operation_count,
            'set_latency_ms': {
                'min': round(min(set_latencies), 3),
                'max': round(max(set_latencies), 3),
                'mean': round(statistics.mean(set_latencies), 3),
                'median': round(statistics.median(set_latencies), 3)
            },
            'get_latency_ms': {
                'min': round(min(get_latencies), 3),
                'max': round(max(get_latencies), 3),
                'mean': round(statistics.mean(get_latencies), 3),
                'median': round(statistics.median(get_latencies), 3)
            },
            'incr_latency_ms': {
                'min': round(min(incr_latencies), 3),
                'max': round(max(incr_latencies), 3),  # CORRIGÉ: était min au lieu de max
                'mean': round(statistics.mean(incr_latencies), 3),
                'median': round(statistics.median(incr_latencies), 3)
            },
            'set_throughput_ops_per_sec': round(operation_count / (sum(set_latencies) / 1000), 2),
            'get_throughput_ops_per_sec': round(operation_count / (sum(get_latencies) / 1000), 2),
            'incr_throughput_ops_per_sec': round(operation_count / (sum(incr_latencies) / 1000), 2)
        }
        
        logger.info(f"\nRésultats:")
        logger.info(f"  SET (latence moyenne): {results['set_latency_ms']['mean']} ms")
        logger.info(f"  GET (latence moyenne): {results['get_latency_ms']['mean']} ms")
        logger.info(f"  INCR (latence moyenne): {results['incr_latency_ms']['mean']} ms")
        logger.info(f"  Débit SET: {results['set_throughput_ops_per_sec']} ops/sec")
        logger.info(f"  Débit GET: {results['get_throughput_ops_per_sec']} ops/sec")
        logger.info(f"  Débit INCR: {results['incr_throughput_ops_per_sec']} ops/sec")
        
        return results
    
    def check_spark_running(self) -> bool:
        """Vérifier que Spark Streaming est actif (non destructif)"""
        try:
            import subprocess
            result = subprocess.run(
                'docker ps --filter "name=rh-bigdata-spark-streaming" --filter "status=running" --format "{{.Names}}"',
                shell=True,
                capture_output=True,
                text=True,
                timeout=5
            )
            return 'rh-bigdata-spark-streaming' in result.stdout
        except Exception as e:
            logger.error(f"Erreur vérification Spark: {e}")
            return False
    
    def run_full_benchmark(self, event_count: int = 100):
        """Exécuter tous les tests de performance"""
        logger.info("\n" + "=" * 80)
        logger.info("SUITE COMPLÈTE DE TESTS DE PERFORMANCE")
        logger.info("=" * 80)
        logger.info(f"Timestamp: {datetime.now().isoformat()}")
        logger.info(f"Session benchmark: {self.benchmark_session_id}")
        logger.info(f"Événements de test: {event_count}")
        
        # Vérifier que Spark est actif
        logger.info("\nVérification préalable...")
        if not self.check_spark_running():
            logger.error("⚠ Spark Streaming n'est pas actif. Arrêt du benchmark.")
            logger.error("Démarrez Spark avant d'exécuter le benchmark.")
            return None
        logger.info("✓ Spark Streaming est actif")
        
        if not self.connect_all():
            logger.error("Échec de connexion aux services")
            return None
        
        all_results = {
            'timestamp': datetime.now().isoformat(),
            'benchmark_session_id': self.benchmark_session_id,
            'configuration': {
                'kafka_bootstrap': self.kafka_bootstrap,
                'mongo_host': f"{self.mongo_host}:{self.mongo_port}",
                'redis_host': f"{self.redis_host}:{self.redis_port}",
                'event_count': event_count
            }
        }
        
        # Test 1: Kafka throughput
        try:
            kafka_results = self.test_kafka_throughput(event_count)
            all_results['test_1_kafka_throughput'] = kafka_results
        except Exception as e:
            logger.error(f"Erreur Test 1: {e}", exc_info=True)
            all_results['test_1_kafka_throughput'] = {'error': str(e)}
        
        # Test 2: Spark latency (attendre un peu après production Kafka)
        logger.info("\nAttente de 15 secondes pour permettre à Spark de traiter...")
        time.sleep(15)
        
        try:
            if 'event_ids' in kafka_results:
                spark_results = self.test_spark_processing_latency(kafka_results['event_ids'])
                all_results['test_2_spark_latency'] = spark_results
        except Exception as e:
            logger.error(f"Erreur Test 2: {e}", exc_info=True)
            all_results['test_2_spark_latency'] = {'error': str(e)}
        
        # Test 3: MongoDB
        try:
            mongo_results = self.test_mongodb_performance(sample_size=50)
            all_results['test_3_mongodb_performance'] = mongo_results
        except Exception as e:
            logger.error(f"Erreur Test 3: {e}", exc_info=True)
            all_results['test_3_mongodb_performance'] = {'error': str(e)}
        
        # Test 4: Redis
        try:
            redis_results = self.test_redis_performance(operation_count=1000)
            all_results['test_4_redis_performance'] = redis_results
        except Exception as e:
            logger.error(f"Erreur Test 4: {e}", exc_info=True)
            all_results['test_4_redis_performance'] = {'error': str(e)}
        
        # Sauvegarder les résultats
        output_dir = Path(__file__).parent.parent / 'tests' / 'results'
        output_dir.mkdir(parents=True, exist_ok=True)
        
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        output_file = output_dir / f'performance_benchmark_{timestamp}.json'
        
        with open(output_file, 'w') as f:
            json.dump(all_results, f, indent=2)
        
        logger.info("\n" + "=" * 80)
        logger.info("RÉSULTATS SAUVEGARDÉS")
        logger.info("=" * 80)
        logger.info(f"Fichier: {output_file}")
        
        # Nettoyage des événements de benchmark de cette session uniquement
        logger.info("\n" + "=" * 80)
        logger.info("NETTOYAGE DES DONNÉES DE TEST")
        logger.info("=" * 80)
        
        try:
            db = self.mongo_client[self.mongo_database]
            collection = db[self.mongo_collection]
            
            # Supprimer UNIQUEMENT les événements de cette session
            delete_filter = {
                'event_source': 'performance_benchmark',
                'event_data._benchmark_session_id': self.benchmark_session_id
            }
            
            delete_result = collection.delete_many(delete_filter)
            logger.info(f"✓ MongoDB: {delete_result.deleted_count} documents de benchmark supprimés")
            logger.info(f"  (Session: {self.benchmark_session_id})")
        except Exception as e:
            logger.warning(f"⚠ Erreur nettoyage MongoDB: {e}")
        
        return all_results
    
    def cleanup(self):
        """Fermer les connexions"""
        if self.kafka_producer:
            self.kafka_producer.close()
        if self.mongo_client:
            self.mongo_client.close()
        if self.redis_client:
            self.redis_client.close()


def main():
    """Point d'entrée"""
    import argparse
    
    parser = argparse.ArgumentParser(description='RH-BigData Performance Benchmark')
    parser.add_argument('--events', type=int, default=100, help='Nombre d\'événements de test (default: 100)')
    args = parser.parse_args()
    
    benchmark = PerformanceBenchmark()
    
    try:
        results = benchmark.run_full_benchmark(event_count=args.events)
        
        if results:
            logger.info("\n✓ Benchmark terminé avec succès")
            sys.exit(0)
        else:
            logger.error("\n✗ Benchmark échoué")
            sys.exit(1)
    
    except KeyboardInterrupt:
        logger.info("\n\nInterrompu par l'utilisateur")
        sys.exit(0)
    
    finally:
        benchmark.cleanup()


if __name__ == "__main__":
    main()
