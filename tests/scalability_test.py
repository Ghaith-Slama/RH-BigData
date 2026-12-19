"""
RH-BigData: Tests de Scalabilité Horizontale
Compare les performances avec différentes configurations Spark
"""

import sys
import os
import json
import time
import subprocess
from pathlib import Path
from datetime import datetime
from typing import Dict
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).parent.parent))
from automation.etl_logger import get_etl_logger

load_dotenv()
logger = get_etl_logger('scalability_test')


class ScalabilityTest:
    """Tests de scalabilité du pipeline streaming"""
    
    def __init__(self):
        self.results_dir = Path(__file__).parent / 'results'
        self.results_dir.mkdir(parents=True, exist_ok=True)
    
    def get_spark_container_stats(self) -> Dict:
        """Récupérer les statistiques du container Spark"""
        try:
            # CPU et mémoire
            stats_cmd = 'docker stats rh-bigdata-spark-streaming --no-stream --format "{{.CPUPerc}},{{.MemUsage}}"'
            result = subprocess.run(
                stats_cmd,
                shell=True,
                capture_output=True,
                text=True,
                timeout=10
            )
            
            if result.returncode == 0:
                cpu_str, mem_str = result.stdout.strip().split(',')
                return {
                    'cpu_percent': cpu_str,
                    'memory_usage': mem_str,
                    'timestamp': datetime.now().isoformat()
                }
        except Exception as e:
            logger.error(f"Erreur récupération stats: {e}")
        
        return {}
    
    def get_spark_configuration(self) -> Dict:
        """Lire la configuration Spark actuelle"""
        try:
            # Lire le docker-compose pour Spark
            compose_file = Path(__file__).parent.parent / 'docker-compose.spark-streaming.yml'
            
            if compose_file.exists():
                with open(compose_file, 'r') as f:
                    content = f.read()
                    
                    # Extraire les configurations importantes
                    config = {
                        'master_mode': 'local[*]',  # De la commande spark-submit
                        'driver_memory': '2g',
                        'executor_memory': '2g',
                        'shuffle_partitions': '10'
                    }
                    
                    # Parser les configs du fichier
                    for line in content.split('\n'):
                        if 'spark.driver.memory' in line:
                            config['driver_memory'] = line.split('=')[1].strip()
                        elif 'spark.executor.memory' in line:
                            config['executor_memory'] = line.split('=')[1].strip()
                        elif 'spark.sql.shuffle.partitions' in line:
                            config['shuffle_partitions'] = line.split('=')[1].strip()
                    
                    return config
        except Exception as e:
            logger.error(f"Erreur lecture config: {e}")
        
        return {}
    
    def get_kafka_partition_info(self) -> Dict:
        """Récupérer les informations sur les partitions Kafka"""
        try:
            # CORRECTION: Utiliser le chemin complet de kafka-topics.sh avec timeout 30 sec
            cmd = 'docker exec rh-bigdata-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic rh-events'
            result = subprocess.run(
                cmd,
                shell=True,
                capture_output=True,
                text=True,
                timeout=30
            )
            
            # Vérifier que la commande a réussi
            if result.returncode != 0:
                # Commande échouée
                logger.error(f"Commande Kafka échouée (returncode={result.returncode})")
                logger.error(f"stderr: {result.stderr}")
                return {
                    'topic': 'rh-events',
                    'partition_count': None,
                    'replication_factor': None,
                    'status': 'COMMAND_ERROR',
                    'error': f'kafka-topics command failed with returncode {result.returncode}',
                    'stderr': result.stderr
                }
            
            # Commande réussie, parser la sortie
            output = result.stdout
            
            if not output or not output.strip():
                logger.error("Sortie Kafka vide")
                return {
                    'topic': 'rh-events',
                    'partition_count': None,
                    'replication_factor': None,
                    'status': 'PARSING_ERROR',
                    'error': 'Empty output from kafka-topics command',
                    'raw_output': output
                }
            
            # Extraire PartitionCount et ReplicationFactor de la première ligne
            partition_count = None
            replication_factor = None
            
            for line in output.split('\n'):
                if 'PartitionCount:' in line:
                    # Parser: "Topic: rh-events  TopicId: ... PartitionCount: 3  ReplicationFactor: 1 ..."
                    try:
                        # Extraire PartitionCount
                        if 'PartitionCount:' in line:
                            parts = line.split('PartitionCount:')
                            if len(parts) > 1:
                                count_str = parts[1].strip().split()[0]
                                partition_count = int(count_str)
                        
                        # Extraire ReplicationFactor
                        if 'ReplicationFactor:' in line:
                            parts = line.split('ReplicationFactor:')
                            if len(parts) > 1:
                                rf_str = parts[1].strip().split()[0]
                                replication_factor = int(rf_str)
                    except (ValueError, IndexError) as e:
                        logger.warning(f"Erreur parsing ligne Kafka: {e}")
                    
                    break  # Première ligne suffit
            
            # Fallback: compter "Partition:" si PartitionCount non trouvé
            if partition_count is None:
                fallback_count = output.count('Partition:')
                if fallback_count > 0:
                    partition_count = fallback_count
                    logger.warning(f"Fallback: détecté {fallback_count} partitions via comptage 'Partition:'")
                else:
                    # Parsing échoué - aucune partition détectée
                    logger.error("Parsing Kafka échoué: PartitionCount non trouvé dans la sortie")
                    return {
                        'topic': 'rh-events',
                        'partition_count': None,
                        'replication_factor': None,
                        'status': 'PARSING_ERROR',
                        'error': 'PartitionCount not found in kafka-topics output',
                        'raw_output': output
                    }
            
            # Vérifier que nous avons bien un résultat valide
            if partition_count is not None and partition_count > 0:
                return {
                    'topic': 'rh-events',
                    'partition_count': partition_count,
                    'replication_factor': replication_factor,
                    'status': 'SUCCESS',
                    'raw_output': output
                }
            else:
                # Résultat invalide
                logger.error(f"Nombre de partitions invalide: {partition_count}")
                return {
                    'topic': 'rh-events',
                    'partition_count': None,
                    'replication_factor': None,
                    'status': 'PARSING_ERROR',
                    'error': f'Invalid partition count: {partition_count}',
                    'raw_output': output
                }
        
        except subprocess.TimeoutExpired:
            # Timeout spécifique
            logger.error("Timeout Kafka (30 sec): commande n'a pas répondu à temps")
            return {
                'topic': 'rh-events',
                'partition_count': None,
                'replication_factor': None,
                'status': 'TIMEOUT',
                'error': 'kafka-topics command timeout after 30 seconds'
            }
        
        except subprocess.CalledProcessError as e:
            # Erreur d'exécution subprocess
            logger.error(f"CalledProcessError: {e}")
            return {
                'topic': 'rh-events',
                'partition_count': None,
                'replication_factor': None,
                'status': 'COMMAND_ERROR',
                'error': f'subprocess.CalledProcessError: {str(e)}'
            }
        
        except Exception as e:
            # Toute autre exception
            logger.error(f"Exception inattendue lors de la détection Kafka: {e}")
            return {
                'topic': 'rh-events',
                'partition_count': None,
                'replication_factor': None,
                'status': 'EXCEPTION',
                'error': str(e)
            }
    
    def measure_processing_time(self, event_count: int = 100) -> Dict:
        """Mesurer le temps de traitement d'un lot d'événements"""
        logger.info(f"Mesure du temps de traitement pour {event_count} événements...")
        
        from pymongo import MongoClient
        
        # Connexion MongoDB
        mongo_client = MongoClient(
            host=os.getenv('MONGO_HOST', 'localhost'),
            port=int(os.getenv('MONGO_PORT', 27017)),
            username=os.getenv('MONGO_ROOT_USER', 'admin'),
            password=os.getenv('MONGO_ROOT_PASSWORD', 'mongodb_rh_2026')
        )
        
        db = mongo_client[os.getenv('MONGO_DATABASE', 'rh_events')]
        collection = db['processed_hr_events']
        
        # Compter les documents avant
        count_before = collection.count_documents({'event_source': 'scalability_test'})
        
        # Produire les événements
        logger.info("Production des événements...")
        start_time = time.time()
        
        cmd = f'.venv\\Scripts\\python.exe streaming\\odoo_kafka_producer.py simulate --count {event_count}'
        subprocess.run(cmd, shell=True, check=True)
        
        production_time = time.time() - start_time
        
        # Attendre le traitement par Spark
        logger.info("Attente du traitement Spark...")
        processing_start = time.time()
        
        timeout = 120
        while True:
            count_after = collection.count_documents({'event_source': 'odoo_simulator'})
            processed = count_after - count_before
            
            if processed >= event_count:
                break
            
            if time.time() - processing_start > timeout:
                logger.warning(f"Timeout: seulement {processed}/{event_count} traités")
                break
            
            time.sleep(2)
        
        processing_time = time.time() - processing_start
        total_time = time.time() - start_time
        
        mongo_client.close()
        
        return {
            'event_count': event_count,
            'production_time_sec': round(production_time, 2),
            'processing_time_sec': round(processing_time, 2),
            'total_time_sec': round(total_time, 2),
            'throughput_events_per_sec': round(event_count / total_time, 2)
        }
    
    def run_scalability_analysis(self, enable_load_test: bool = False):
        """
        Analyser la scalabilité actuelle
        
        Args:
            enable_load_test: Si True, exécute un test de charge (génère des événements).
                             Par défaut False (analyse statique uniquement).
        """
        logger.info("=" * 80)
        logger.info("ANALYSE DE SCALABILITÉ")
        logger.info("=" * 80)
        logger.info(f"Timestamp: {datetime.now().isoformat()}")
        logger.info(f"Mode: {'ANALYSE STATIQUE + TEST DE CHARGE' if enable_load_test else 'ANALYSE STATIQUE UNIQUEMENT'}")
        
        results = {
            'timestamp': datetime.now().isoformat(),
            'analysis_type': 'static_with_load_test' if enable_load_test else 'static_only',
            'configuration_actuelle': {}
        }
        
        # 1. Configuration Spark
        logger.info("\n[1/4] Analyse de la configuration Spark...")
        spark_config = self.get_spark_configuration()
        results['configuration_actuelle']['spark'] = spark_config
        
        logger.info(f"  Mode master: {spark_config.get('master_mode', 'N/A')}")
        logger.info(f"  Driver memory: {spark_config.get('driver_memory', 'N/A')}")
        logger.info(f"  Executor memory: {spark_config.get('executor_memory', 'N/A')}")
        logger.info(f"  Shuffle partitions: {spark_config.get('shuffle_partitions', 'N/A')}")
        
        # 2. Configuration Kafka
        logger.info("\n[2/4] Analyse des partitions Kafka...")
        kafka_info = self.get_kafka_partition_info()
        results['configuration_actuelle']['kafka'] = kafka_info
        
        logger.info(f"  Topic: {kafka_info.get('topic', 'N/A')}")
        
        # Affichage conditionnel selon détection
        partition_count = kafka_info.get('partition_count')
        if partition_count is not None:
            logger.info(f"  Partitions: {partition_count}")
        else:
            status = kafka_info.get('status', 'UNKNOWN')
            error = kafka_info.get('error', 'Unknown error')
            logger.warning(f"  Partitions: Information indisponible")
            logger.warning(f"  Statut: {status}")
            logger.warning(f"  Erreur: {error}")
        
        # 3. Statistiques container
        logger.info("\n[3/4] Statistiques des ressources...")
        container_stats = self.get_spark_container_stats()
        results['configuration_actuelle']['container_stats'] = container_stats
        
        logger.info(f"  CPU: {container_stats.get('cpu_percent', 'N/A')}")
        logger.info(f"  Mémoire: {container_stats.get('memory_usage', 'N/A')}")
        
        # 4. Test de performance (OPTIONNEL)
        if enable_load_test:
            logger.info("\n[4/4] Test de charge avec configuration actuelle...")
            logger.info("⚠ ATTENTION: Ce test va générer 50 événements de simulation")
            perf_results = self.measure_processing_time(event_count=50)
            results['performance_actuelle'] = perf_results
            
            logger.info(f"  Temps production: {perf_results['production_time_sec']} sec")
            logger.info(f"  Temps traitement: {perf_results['processing_time_sec']} sec")
            logger.info(f"  Temps total: {perf_results['total_time_sec']} sec")
            logger.info(f"  Débit: {perf_results['throughput_events_per_sec']} événements/sec")
        else:
            logger.info("\n[4/4] Test de charge désactivé (analyse statique uniquement)")
            results['performance_actuelle'] = {
                'status': 'SKIPPED',
                'reason': 'Load test not enabled (use --enable-load-test to activate)'
            }
        
        # Analyse des limitations
        logger.info("\n" + "=" * 80)
        logger.info("ANALYSE DES LIMITATIONS")
        logger.info("=" * 80)
        
        limitations = []
        recommendations = []
        
        # Vérifier mode Spark
        if 'local[*]' in spark_config.get('master_mode', ''):
            limitations.append("Mode Spark local[*]: tous les workers sur un seul processus")
            recommendations.append("Déployer Spark en mode cluster (standalone/YARN) avec workers séparés")
        
        # Vérifier partitions Kafka
        partition_count = kafka_info.get('partition_count')
        if partition_count is not None:
            # Détection réussie, analyser le nombre
            if partition_count <= 3:
                limitations.append(f"Kafka: seulement {partition_count} partitions")
                recommendations.append(f"Augmenter à 6-10 partitions pour améliorer le parallélisme")
        else:
            # Détection échouée
            kafka_status = kafka_info.get('status', 'UNKNOWN')
            limitations.append(f"Kafka: information partitions indisponible (statut: {kafka_status})")
            recommendations.append("Vérifier la connectivité Kafka et réessayer la détection")
        
        # Vérifier broker Kafka
        limitations.append("Kafka: 1 seul broker (replication factor = 1)")
        recommendations.append("Déployer un cluster Kafka avec 3 brokers minimum")
        
        # Vérifier MongoDB/Redis
        limitations.append("MongoDB: instance unique (pas de replica set)")
        limitations.append("Redis: instance unique (pas de cluster)")
        recommendations.append("Déployer MongoDB replica set (3 nodes)")
        recommendations.append("Déployer Redis cluster ou sentinel (3 nodes)")
        
        results['limitations'] = limitations
        results['recommendations'] = recommendations
        results['scalability_note'] = (
            "IMPORTANT: Cette analyse identifie les limitations de configuration. "
            "Aucun test de scalabilité horizontale réel n'a été effectué. "
            "Pour tester la scalabilité, il faudrait déployer des workers/nodes supplémentaires."
        )
        
        for i, limit in enumerate(limitations, 1):
            logger.info(f"  {i}. {limit}")
        
        logger.info("\n" + "=" * 80)
        logger.info("RECOMMANDATIONS")
        logger.info("=" * 80)
        
        for i, rec in enumerate(recommendations, 1):
            logger.info(f"  {i}. {rec}")
        
        logger.info("\n" + "=" * 80)
        logger.info("NOTE IMPORTANTE")
        logger.info("=" * 80)
        logger.info("Cette analyse est basée sur la configuration actuelle.")
        logger.info("Aucun worker ou nœud supplémentaire n'a été déployé.")
        logger.info("Les tests de scalabilité horizontale nécessitent une infrastructure distribuée.")
        
        # Sauvegarder résultats
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        output_file = self.results_dir / f'scalability_analysis_{timestamp}.json'
        
        with open(output_file, 'w') as f:
            json.dump(results, f, indent=2)
        
        logger.info("\n" + "=" * 80)
        logger.info(f"Résultats sauvegardés: {output_file}")
        logger.info("=" * 80)
        
        return results


def main():
    """Point d'entrée"""
    import argparse
    
    parser = argparse.ArgumentParser(description='RH-BigData Scalability Analysis')
    parser.add_argument('--enable-load-test', action='store_true',
                        help='Activer le test de charge (génère 50 événements)')
    args = parser.parse_args()
    
    test = ScalabilityTest()
    
    try:
        results = test.run_scalability_analysis(enable_load_test=args.enable_load_test)
        
        logger.info("\n✓ Analyse de scalabilité terminée")
        sys.exit(0)
    
    except KeyboardInterrupt:
        logger.info("\n\nInterrompu par l'utilisateur")
        sys.exit(0)
    
    except Exception as e:
        logger.error(f"Erreur: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
