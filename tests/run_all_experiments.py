"""
RH-BigData: Orchestrateur de Tous les Tests Expérimentaux
Exécute les 4 phases de tests demandées par le professeur
"""

import sys
import os
import json
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).parent.parent))
from automation.etl_logger import get_etl_logger

load_dotenv()
logger = get_etl_logger('run_all_experiments')


def run_phase_1_performance():
    """Phase 1: Benchmark des performances"""
    logger.info("\n" + "=" * 80)
    logger.info("PHASE 1: BENCHMARK DES PERFORMANCES")
    logger.info("=" * 80)
    
    from tests.performance_benchmark import PerformanceBenchmark
    
    benchmark = PerformanceBenchmark()
    
    try:
        results = benchmark.run_full_benchmark(event_count=100)
        return results
    finally:
        benchmark.cleanup()


def run_phase_2_scalability(enable_load_test: bool = False):
    """Phase 2: Tests de scalabilité"""
    logger.info("\n" + "=" * 80)
    logger.info("PHASE 2: ANALYSE DE SCALABILITÉ")
    logger.info("=" * 80)
    
    from tests.scalability_test import ScalabilityTest
    
    test = ScalabilityTest()
    results = test.run_scalability_analysis(enable_load_test=enable_load_test)
    
    return results


def run_phase_3_fault_tolerance(skip_mongodb: bool = True, enable_spark_restart: bool = False):
    """Phase 3: Tests de tolérance aux pannes"""
    logger.info("\n" + "=" * 80)
    logger.info("PHASE 3: TESTS DE TOLÉRANCE AUX PANNES")
    logger.info("=" * 80)
    
    from tests.fault_tolerance_test import FaultToleranceTest
    
    test = FaultToleranceTest()
    results = test.run_all_tests(skip_mongodb=skip_mongodb, enable_spark_restart=enable_spark_restart)
    
    return results


def generate_final_report(all_results: dict):
    """Générer un rapport consolidé"""
    logger.info("\n" + "=" * 80)
    logger.info("GÉNÉRATION DU RAPPORT FINAL")
    logger.info("=" * 80)
    
    report = {
        'timestamp': datetime.now().isoformat(),
        'project': 'RH-BigData',
        'tests_executed': {
            'phase_1_performance': 'phase_1' in all_results,
            'phase_2_scalability': 'phase_2' in all_results,
            'phase_3_fault_tolerance': 'phase_3' in all_results
        },
        'results': all_results
    }
    
    # Résumé des métriques clés
    summary = {}
    
    # Phase 1: Métriques de performance
    if 'phase_1' in all_results:
        p1 = all_results['phase_1']
        
        if 'test_1_kafka_throughput' in p1:
            summary['kafka_throughput_events_per_sec'] = p1['test_1_kafka_throughput'].get('throughput_events_per_sec')
        
        if 'test_2_spark_latency' in p1 and p1['test_2_spark_latency'].get('end_to_end_latency_sec'):
            latency = p1['test_2_spark_latency']['end_to_end_latency_sec']
            summary['spark_latency_mean_sec'] = latency.get('mean')
            summary['spark_latency_p95_sec'] = latency.get('p95')
        
        if 'test_3_mongodb_performance' in p1:
            mongo = p1['test_3_mongodb_performance']
            summary['mongodb_write_latency_mean_ms'] = mongo.get('write_latency_ms', {}).get('mean')
            summary['mongodb_write_throughput_ops_per_sec'] = mongo.get('write_throughput_ops_per_sec')
        
        if 'test_4_redis_performance' in p1:
            redis_perf = p1['test_4_redis_performance']
            summary['redis_incr_latency_mean_ms'] = redis_perf.get('incr_latency_ms', {}).get('mean')
            summary['redis_incr_throughput_ops_per_sec'] = redis_perf.get('incr_throughput_ops_per_sec')
    
    # Phase 2: Limitations de scalabilité
    if 'phase_2' in all_results:
        p2 = all_results['phase_2']
        summary['scalability_limitations'] = p2.get('limitations', [])
        summary['scalability_recommendations'] = p2.get('recommendations', [])
    
    # Phase 3: Tolérance aux pannes
    if 'phase_3' in all_results:
        p3 = all_results['phase_3']
        
        if 'tests' in p3:
            summary['fault_tolerance_tests'] = {}
            
            for test_name, test_result in p3['tests'].items():
                summary['fault_tolerance_tests'][test_name] = {
                    'status': test_result.get('status', 'UNKNOWN')
                }
                
                if test_name == 'mongodb_unavailability' and test_result.get('status') != 'SKIPPED':
                    summary['fault_tolerance_tests'][test_name]['rto_seconds'] = test_result.get('rto_seconds')
                    summary['fault_tolerance_tests'][test_name]['data_loss_percent'] = test_result.get('data_loss_percent')
    
    report['summary'] = summary
    
    # Sauvegarder le rapport
    results_dir = Path(__file__).parent / 'results'
    results_dir.mkdir(parents=True, exist_ok=True)
    
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    report_file = results_dir / f'FINAL_REPORT_{timestamp}.json'
    
    with open(report_file, 'w') as f:
        json.dump(report, f, indent=2)
    
    logger.info(f"✓ Rapport sauvegardé: {report_file}")
    
    # Afficher le résumé
    logger.info("\n" + "=" * 80)
    logger.info("RÉSUMÉ DES RÉSULTATS")
    logger.info("=" * 80)
    
    if summary:
        logger.info("\nMÉTRIQUES CLÉS:")
        
        if 'kafka_throughput_events_per_sec' in summary:
            logger.info(f"  Kafka Throughput: {summary['kafka_throughput_events_per_sec']} événements/sec")
        
        if 'spark_latency_mean_sec' in summary:
            logger.info(f"  Spark Latency (moyenne): {summary['spark_latency_mean_sec']} sec")
        
        if 'mongodb_write_latency_mean_ms' in summary:
            logger.info(f"  MongoDB Write Latency: {summary['mongodb_write_latency_mean_ms']} ms")
        
        if 'redis_incr_latency_mean_ms' in summary:
            logger.info(f"  Redis INCR Latency: {summary['redis_incr_latency_mean_ms']} ms")
        
        if 'fault_tolerance_tests' in summary:
            logger.info("\nTOLÉRANCE AUX PANNES:")
            for test_name, test_summary in summary['fault_tolerance_tests'].items():
                logger.info(f"  {test_name}: {test_summary['status']}")
                if 'rto_seconds' in test_summary:
                    logger.info(f"    RTO: {test_summary['rto_seconds']} sec")
                if 'data_loss_percent' in test_summary:
                    logger.info(f"    Data Loss: {test_summary['data_loss_percent']}%")
    
    return report


def main():
    """Point d'entrée principal"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Exécuter tous les tests expérimentaux RH-BigData')
    parser.add_argument('--phase', choices=['1', '2', '3', 'all'], default='all',
                        help='Phase à exécuter (1: Performance, 2: Scalabilité, 3: Tolérance aux pannes, all: Toutes)')
    
    # Options pour Phase 2 (scalabilité)
    parser.add_argument('--enable-load-test', action='store_true',
                        help='Phase 2: Activer le test de charge (génère 50 événements)')
    
    # Options pour Phase 3 (tolérance aux pannes)
    parser.add_argument('--enable-spark-restart', action='store_true',
                        help='Phase 3: Activer le test de redémarrage Spark')
    parser.add_argument('--enable-mongodb-test', action='store_true',
                        help='Phase 3: Activer le test MongoDB (DESTRUCTIF)')
    
    args = parser.parse_args()
    
    logger.info("=" * 80)
    logger.info("RH-BIGDATA: SUITE COMPLÈTE DE TESTS EXPÉRIMENTAUX")
    logger.info("=" * 80)
    logger.info(f"Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"Phase sélectionnée: {args.phase}")
    logger.info("\nMODE DE SÉCURITÉ:")
    logger.info(f"  - Phase 2 load test: {'ENABLED' if args.enable_load_test else 'DISABLED (default)'}")
    logger.info(f"  - Phase 3 Spark restart: {'ENABLED' if args.enable_spark_restart else 'DISABLED (default)'}")
    logger.info(f"  - Phase 3 MongoDB test: {'ENABLED (risqué!)' if args.enable_mongodb_test else 'DISABLED (default)'}")
    
    all_results = {}
    
    try:
        # Phase 1: Performance (toujours non destructif)
        if args.phase in ['1', 'all']:
            try:
                phase1_results = run_phase_1_performance()
                all_results['phase_1'] = phase1_results
                logger.info("\n✓ Phase 1 terminée")
            except Exception as e:
                logger.error(f"✗ Phase 1 échouée: {e}", exc_info=True)
                all_results['phase_1'] = {'error': str(e)}
        
        # Phase 2: Scalabilité (non destructif par défaut)
        if args.phase in ['2', 'all']:
            try:
                phase2_results = run_phase_2_scalability(enable_load_test=args.enable_load_test)
                all_results['phase_2'] = phase2_results
                logger.info("\n✓ Phase 2 terminée")
            except Exception as e:
                logger.error(f"✗ Phase 2 échouée: {e}", exc_info=True)
                all_results['phase_2'] = {'error': str(e)}
        
        # Phase 3: Tolérance aux pannes (non destructif par défaut)
        if args.phase in ['3', 'all']:
            # Inverser pour skip_mongodb: si enable_mongodb_test=True, alors skip=False
            skip_mongodb = not args.enable_mongodb_test
            
            try:
                phase3_results = run_phase_3_fault_tolerance(
                    skip_mongodb=skip_mongodb,
                    enable_spark_restart=args.enable_spark_restart
                )
                all_results['phase_3'] = phase3_results
                logger.info("\n✓ Phase 3 terminée")
            except Exception as e:
                logger.error(f"✗ Phase 3 échouée: {e}", exc_info=True)
                all_results['phase_3'] = {'error': str(e)}
        
        # Générer le rapport final
        if all_results:
            report = generate_final_report(all_results)
            
            logger.info("\n" + "=" * 80)
            logger.info("✓ TOUS LES TESTS TERMINÉS")
            logger.info("=" * 80)
            
            return 0
        else:
            logger.error("Aucun résultat généré")
            return 1
    
    except KeyboardInterrupt:
        logger.info("\n\nInterrompu par l'utilisateur")
        
        # Sauvegarder les résultats partiels
        if all_results:
            logger.info("Sauvegarde des résultats partiels...")
            generate_final_report(all_results)
        
        return 130
    
    except Exception as e:
        logger.error(f"Erreur fatale: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
