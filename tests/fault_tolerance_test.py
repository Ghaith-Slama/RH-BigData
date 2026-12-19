"""
RH-BigData: Tests de Tolérance aux Pannes
Évalue la résilience du système face aux pannes
"""

import sys
import os
import json
import time
import uuid
import subprocess
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, List
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).parent.parent))
from automation.etl_logger import get_etl_logger
from pymongo import MongoClient
import redis
from kafka import KafkaProducer

load_dotenv()
logger = get_etl_logger('fault_tolerance_test')


class FaultToleranceTest:
    """Tests de tolérance aux pannes"""
    
    def __init__(self):
        self.results_dir = Path(__file__).parent / 'results'
        self.results_dir.mkdir(parents=True, exist_ok=True)
        
        # Configuration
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
    
    def create_test_event(self, sequence: int, test_id: str) -> Dict:
        """Créer un événement de test identifiable"""
        event_id = str(uuid.uuid4())
        
        event = {
            'event_id': event_id,
            'event_type': 'EMPLOYEE_UPDATED',
            'event_timestamp': datetime.now(timezone.utc).isoformat(),
            'event_source': 'fault_tolerance_test',
            'employee_id': 6000 + sequence,
            'event_data': {
                'name': f'FT Test {test_id} #{sequence}',
                'department_id': 600,
                'department_name': 'Fault Tolerance Testing',
                'job_title': f'Test Position {sequence}',
                'work_email': f'ft{sequence}@test.local',
                'work_phone': None,
                'odoo_create_date': datetime.now(timezone.utc).isoformat(),
                'odoo_write_date': datetime.now(timezone.utc).isoformat(),
                '_is_simulation': True,
                '_test_id': test_id,
                '_test_sequence': sequence
            },
            'schema_version': '1.0.0'
        }
        
        return event
    
    def publish_events(self, event_count: int, test_id: str) -> List[str]:
        """Publier des événements de test"""
        logger.info(f"Publication de {event_count} événements (test_id: {test_id})...")
        
        producer = KafkaProducer(
            bootstrap_servers=self.kafka_bootstrap,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None,
            acks='all',
            retries=3
        )
        
        event_ids = []
        
        for i in range(event_count):
            event = self.create_test_event(i + 1, test_id)
            event_ids.append(event['event_id'])
            
            producer.send(
                self.kafka_topic,
                key=event['employee_id'],
                value=event
            )
        
        producer.flush()
        producer.close()
        
        logger.info(f"✓ {event_count} événements publiés")
        return event_ids
    
    def verify_events_in_mongodb(self, test_id: str, expected_count: int, timeout: int = 60) -> Dict:
        """Vérifier que les événements sont dans MongoDB"""
        logger.info(f"Vérification MongoDB (test_id: {test_id})...")
        
        mongo_client = MongoClient(
            host=self.mongo_host,
            port=self.mongo_port,
            username=self.mongo_user,
            password=self.mongo_password
        )
        
        db = mongo_client[self.mongo_database]
        collection = db[self.mongo_collection]
        
        start_time = time.time()
        
        while True:
            found_count = collection.count_documents({
                'event_data._test_id': test_id
            })
            
            if found_count >= expected_count:
                break
            
            if time.time() - start_time > timeout:
                logger.warning(f"Timeout: {found_count}/{expected_count} trouvés")
                break
            
            time.sleep(2)
        
        # Vérifier l'unicité des event_id
        docs = list(collection.find({'event_data._test_id': test_id}))
        event_ids = [doc['event_id'] for doc in docs]
        unique_ids = set(event_ids)
        
        duplicates = len(event_ids) - len(unique_ids)
        
        mongo_client.close()
        
        result = {
            'expected_count': expected_count,
            'found_count': found_count,
            'missing_count': expected_count - found_count,
            'duplicate_count': duplicates,
            'wait_time_sec': round(time.time() - start_time, 2)
        }
        
        logger.info(f"  Attendus: {expected_count}")
        logger.info(f"  Trouvés: {found_count}")
        logger.info(f"  Manquants: {result['missing_count']}")
        logger.info(f"  Doublons: {duplicates}")
        
        return result
    
    def test_mongodb_unavailability(self) -> Dict:
        """
        Test: Indisponibilité temporaire de MongoDB
        Scénario: Arrêter MongoDB, envoyer événements, redémarrer, vérifier récupération
        """
        logger.info("\n" + "=" * 80)
        logger.info("TEST: INDISPONIBILITÉ TEMPORAIRE MONGODB")
        logger.info("=" * 80)
        
        test_id = f'mongo_unavail_{int(time.time())}'
        event_count = 20
        
        results = {
            'test_id': test_id,
            'event_count': event_count,
            'scenario': 'MongoDB indisponible pendant envoi événements'
        }
        
        logger.info("\n⚠ ATTENTION: Ce test va arrêter temporairement MongoDB")
        logger.info("Les événements envoyés pendant l'arrêt seront perdus ou bufferisés")
        
        # Étape 1: Arrêter MongoDB
        logger.info("\n[1/5] Arrêt de MongoDB...")
        stop_time = datetime.now().isoformat()
        
        subprocess.run('docker stop rh-bigdata-mongodb', shell=True, check=True)
        logger.info(f"✓ MongoDB arrêté à {stop_time}")
        time.sleep(5)
        
        results['mongodb_stop_time'] = stop_time
        
        # Étape 2: Envoyer événements pendant l'indisponibilité
        logger.info(f"\n[2/5] Envoi de {event_count} événements (MongoDB arrêté)...")
        
        try:
            event_ids = self.publish_events(event_count, test_id)
            results['events_published_during_outage'] = len(event_ids)
            logger.info(f"✓ Événements publiés sur Kafka")
        except Exception as e:
            logger.error(f"Erreur publication: {e}")
            results['publication_error'] = str(e)
        
        # Étape 3: Attendre un peu
        logger.info("\n[3/5] Attente de 10 secondes...")
        time.sleep(10)
        
        # Étape 4: Redémarrer MongoDB
        logger.info("\n[4/5] Redémarrage de MongoDB...")
        restart_time = datetime.now().isoformat()
        
        subprocess.run('docker start rh-bigdata-mongodb', shell=True, check=True)
        logger.info(f"✓ MongoDB redémarré à {restart_time}")
        
        results['mongodb_restart_time'] = restart_time
        
        # Calculer RTO
        from datetime import datetime as dt
        stop_dt = dt.fromisoformat(stop_time)
        restart_dt = dt.fromisoformat(restart_time)
        rto_seconds = (restart_dt - stop_dt).total_seconds()
        results['rto_seconds'] = round(rto_seconds, 2)
        
        logger.info(f"  RTO (Recovery Time Objective): {rto_seconds} secondes")
        
        # Attendre que MongoDB soit prêt
        logger.info("  Attente stabilisation MongoDB...")
        time.sleep(15)
        
        # Étape 5: Vérifier la récupération
        logger.info("\n[5/5] Vérification de la récupération...")
        
        verification = self.verify_events_in_mongodb(test_id, event_count, timeout=90)
        results['verification'] = verification
        
        # Analyse
        data_loss = verification['missing_count']
        results['data_loss_events'] = data_loss
        results['data_loss_percent'] = round((data_loss / event_count) * 100, 2)
        
        logger.info("\n" + "-" * 80)
        logger.info("RÉSULTAT DU TEST")
        logger.info("-" * 80)
        logger.info(f"  RTO: {rto_seconds} secondes")
        logger.info(f"  Événements perdus: {data_loss}/{event_count} ({results['data_loss_percent']}%)")
        
        if data_loss == 0:
            logger.info("  ✓ SUCCÈS: Aucune perte de données")
            results['status'] = 'SUCCESS'
        elif data_loss < event_count:
            logger.warning(f"  ⚠ PARTIEL: {data_loss} événements perdus")
            results['status'] = 'PARTIAL'
        else:
            logger.error("  ✗ ÉCHEC: Tous les événements perdus")
            results['status'] = 'FAILED'
        
        return results
    
    def test_spark_restart_recovery(self) -> Dict:
        """
        Test: Redémarrage Spark avec récupération checkpoint
        Vérifie qu'aucun événement n'est retraité
        """
        logger.info("\n" + "=" * 80)
        logger.info("TEST: REDÉMARRAGE SPARK AVEC CHECKPOINT")
        logger.info("=" * 80)
        
        test_id = f'spark_restart_{int(time.time())}'
        event_count = 15
        
        results = {
            'test_id': test_id,
            'event_count': event_count
        }
        
        # Étape 1: Envoyer événements
        logger.info(f"\n[1/4] Envoi de {event_count} événements...")
        event_ids = self.publish_events(event_count, test_id)
        
        # Étape 2: Attendre traitement
        logger.info("\n[2/4] Attente du traitement...")
        time.sleep(20)
        
        # Compter avant redémarrage
        verification_before = self.verify_events_in_mongodb(test_id, event_count, timeout=30)
        results['before_restart'] = verification_before
        
        # Étape 3: Redémarrer Spark
        logger.info("\n[3/4] Redémarrage du container Spark...")
        restart_time = datetime.now().isoformat()
        
        subprocess.run('docker restart rh-bigdata-spark-streaming', shell=True, check=True)
        logger.info(f"✓ Spark redémarré à {restart_time}")
        results['spark_restart_time'] = restart_time
        
        # Attendre démarrage
        logger.info("  Attente démarrage Spark (45 sec)...")
        time.sleep(45)
        
        # Étape 4: Vérifier qu'aucun doublon n'a été créé
        logger.info("\n[4/4] Vérification après redémarrage...")
        verification_after = self.verify_events_in_mongodb(test_id, event_count, timeout=30)
        results['after_restart'] = verification_after
        
        # Analyse
        logger.info("\n" + "-" * 80)
        logger.info("RÉSULTAT DU TEST")
        logger.info("-" * 80)
        logger.info(f"  Avant redémarrage: {verification_before['found_count']} événements")
        logger.info(f"  Après redémarrage: {verification_after['found_count']} événements")
        logger.info(f"  Doublons créés: {verification_after['duplicate_count']}")
        
        if verification_after['duplicate_count'] == 0:
            logger.info("  ✓ SUCCÈS: Aucun doublon (idempotence préservée)")
            results['status'] = 'SUCCESS'
        else:
            logger.error(f"  ✗ ÉCHEC: {verification_after['duplicate_count']} doublons créés")
            results['status'] = 'FAILED'
        
        return results
    
    def run_all_tests(self, skip_mongodb: bool = True, enable_spark_restart: bool = False):
        """
        Exécuter les tests de tolérance aux pannes
        
        Args:
            skip_mongodb: Si True (défaut), saute le test MongoDB (destructif)
            enable_spark_restart: Si True, active le test de redémarrage Spark
        """
        logger.info("\n" + "=" * 80)
        logger.info("SUITE DE TESTS DE TOLÉRANCE AUX PANNES")
        logger.info("=" * 80)
        logger.info(f"Timestamp: {datetime.now().isoformat()}")
        logger.info(f"Mode MongoDB: {'SKIPPED (safe mode)' if skip_mongodb else 'ENABLED (destructive)'}")
        logger.info(f"Mode Spark restart: {'ENABLED' if enable_spark_restart else 'DISABLED'}")
        
        all_results = {
            'timestamp': datetime.now().isoformat(),
            'tests': {},
            'configuration': {
                'skip_mongodb_test': skip_mongodb,
                'enable_spark_restart_test': enable_spark_restart
            }
        }
        
        # Test 1: Spark restart (OPTIONNEL - nécessite activation explicite)
        if enable_spark_restart:
            logger.info("\n" + "=" * 80)
            logger.info("Test 1: Redémarrage Spark (validation checkpoint)")
            logger.info("=" * 80)
            logger.info("⚠ ATTENTION: Ce test va redémarrer le container Spark (45 sec d'indisponibilité)")
            logger.info("Pressez Ctrl+C dans les 10 secondes pour annuler...")
            
            try:
                time.sleep(10)
                spark_results = self.test_spark_restart_recovery()
                all_results['tests']['spark_restart'] = spark_results
            except KeyboardInterrupt:
                logger.info("\n\nTest Spark annulé par l'utilisateur")
                all_results['tests']['spark_restart'] = {'status': 'SKIPPED', 'reason': 'User cancelled'}
            except Exception as e:
                logger.error(f"Erreur Test Spark: {e}", exc_info=True)
                all_results['tests']['spark_restart'] = {'error': str(e), 'status': 'ERROR'}
        else:
            logger.info("\nTest 1: Redémarrage Spark - DÉSACTIVÉ")
            logger.info("  Utilisez --enable-spark-restart pour activer ce test")
            all_results['tests']['spark_restart'] = {
                'status': 'SKIPPED',
                'reason': 'Not enabled (use --enable-spark-restart)'
            }
        
        # Test 2: MongoDB unavailability (OPTIONNEL - par défaut désactivé)
        if not skip_mongodb:
            logger.info("\n" + "=" * 80)
            logger.info("Test 2: Indisponibilité MongoDB")
            logger.info("=" * 80)
            logger.info("⚠⚠⚠ ATTENTION - TEST DESTRUCTIF ⚠⚠⚠")
            logger.info("Ce test va arrêter MongoDB temporairement.")
            logger.info("Cela peut causer un crash de la streaming query Spark.")
            logger.info("\nPressez Ctrl+C pour annuler, ou attendez 10 secondes pour continuer...")
            
            try:
                time.sleep(10)
                mongo_results = self.test_mongodb_unavailability()
                all_results['tests']['mongodb_unavailability'] = mongo_results
            except KeyboardInterrupt:
                logger.info("\n\nTest MongoDB annulé par l'utilisateur")
                all_results['tests']['mongodb_unavailability'] = {'status': 'SKIPPED', 'reason': 'User cancelled'}
            except Exception as e:
                logger.error(f"Erreur Test MongoDB: {e}", exc_info=True)
                all_results['tests']['mongodb_unavailability'] = {'error': str(e), 'status': 'ERROR'}
        else:
            logger.info("\nTest 2: Indisponibilité MongoDB - DÉSACTIVÉ (safe mode)")
            logger.info("  Ce test est destructif et désactivé par défaut")
            logger.info("  Utilisez --enable-mongodb-test pour l'activer (risqué)")
            all_results['tests']['mongodb_unavailability'] = {
                'status': 'SKIPPED',
                'reason': 'Destructive test disabled by default (use --enable-mongodb-test to activate)'
            }
        
        # Sauvegarder résultats
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        output_file = self.results_dir / f'fault_tolerance_test_{timestamp}.json'
        
        with open(output_file, 'w') as f:
            json.dump(all_results, f, indent=2)
        
        logger.info("\n" + "=" * 80)
        logger.info("RÉSUMÉ DES TESTS")
        logger.info("=" * 80)
        
        for test_name, test_result in all_results['tests'].items():
            status = test_result.get('status', 'UNKNOWN')
            logger.info(f"  {test_name}: {status}")
        
        logger.info("\n" + "=" * 80)
        logger.info(f"Résultats sauvegardés: {output_file}")
        logger.info("=" * 80)
        
        return all_results


def main():
    """Point d'entrée"""
    import argparse
    
    parser = argparse.ArgumentParser(description='RH-BigData Fault Tolerance Tests')
    parser.add_argument('--enable-spark-restart', action='store_true',
                        help='Activer le test de redémarrage Spark (45 sec indisponibilité)')
    parser.add_argument('--enable-mongodb-test', action='store_true',
                        help='Activer le test MongoDB (DESTRUCTIF - peut crasher Spark)')
    args = parser.parse_args()
    
    test = FaultToleranceTest()
    
    # Inverser skip_mongodb: si enable_mongodb_test=True, alors skip_mongodb=False
    skip_mongodb = not args.enable_mongodb_test
    
    try:
        results = test.run_all_tests(
            skip_mongodb=skip_mongodb,
            enable_spark_restart=args.enable_spark_restart
        )
        
        logger.info("\n✓ Tests de tolérance aux pannes terminés")
        sys.exit(0)
    
    except KeyboardInterrupt:
        logger.info("\n\nInterrompu par l'utilisateur")
        sys.exit(0)
    
    except Exception as e:
        logger.error(f"Erreur: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
