================================================================================
RH-BIGDATA: GUIDE D'EXÉCUTION DES TESTS EXPÉRIMENTAUX
================================================================================
Version: 1.0 - Validé le 2026-12-18
Statut: PRÊT POUR EXÉCUTION
================================================================================

RÉSUMÉ
================================================================================
4 scripts de test créés et validés pour évaluer les performances,
la scalabilité et la tolérance aux pannes du pipeline Big Data.

✓ Syntaxe Python validée (py_compile)
✓ Bugs critiques corrigés
✓ Tests destructifs désactivés par défaut
✓ Mode sécurité activé par défaut


SCRIPTS DISPONIBLES
================================================================================

1. tests/performance_benchmark.py
   Mesure les performances Kafka/Spark/MongoDB/Redis
   
2. tests/scalability_test.py
   Analyse la scalabilité horizontale (statique par défaut)
   
3. tests/fault_tolerance_test.py
   Teste la tolérance aux pannes (tous tests désactivés par défaut)
   
4. tests/run_all_experiments.py
   Orchestrateur central - Exécute toutes les phases


MODES D'EXÉCUTION
================================================================================

MODE 1: PHASE PAR PHASE (recommandé pour débutants)
------------------------------------------------------------

Phase 1 uniquement (benchmark de performance):
  python tests/run_all_experiments.py --phase 1
  
Phase 2 uniquement (analyse scalabilité):
  python tests/run_all_experiments.py --phase 2
  
Phase 3 uniquement (tolérance aux pannes - safe mode):
  python tests/run_all_experiments.py --phase 3


MODE 2: TOUTES LES PHASES EN MODE SÉCURISÉ (défaut)
------------------------------------------------------------
  python tests/run_all_experiments.py --phase all

Comportement:
  ✓ Phase 1: Benchmark complet (génère 100 événements contrôlés)
  ✓ Phase 2: Analyse statique uniquement
  ✗ Phase 3: Tous tests désactivés (safe mode)


MODE 3: ACTIVER TESTS DE CHARGE (Phase 2)
------------------------------------------------------------
  python tests/run_all_experiments.py --phase 2 --enable-load-test

Action:
  ✓ Génère 50 événements de simulation
  ✓ Mesure temps de traitement
  ⚠ Attention: génère des données de test


MODE 4: ACTIVER TESTS DESTRUCTIFS (Phase 3)
------------------------------------------------------------
Test Spark restart uniquement:
  python tests/run_all_experiments.py --phase 3 --enable-spark-restart
  ⚠ 45 secondes d'indisponibilité

Test MongoDB uniquement (RISQUÉ):
  python tests/run_all_experiments.py --phase 3 --enable-mongodb-test
  ⚠⚠⚠ Peut crasher Spark

Les deux tests destructifs:
  python tests/run_all_experiments.py --phase 3 --enable-spark-restart --enable-mongodb-test
  ⚠⚠⚠ TRÈS RISQUÉ - Réservé aux experts


MODE 5: EXÉCUTION COMPLÈTE AVEC TOUS LES TESTS
------------------------------------------------------------
  python tests/run_all_experiments.py --phase all --enable-load-test --enable-spark-restart --enable-mongodb-test

⚠⚠⚠ ATTENTION: Mode le plus complet mais le plus risqué
Recommandé uniquement pour environnement de test dédié


EXÉCUTION DIRECTE DES SCRIPTS INDIVIDUELS
================================================================================

Script 1: Performance Benchmark
------------------------------------------------------------
Commande:
  python tests/performance_benchmark.py --events 100

Options:
  --events N : Nombre d'événements de test (défaut: 100)

Actions:
  ✓ Connexion Kafka/MongoDB/Redis
  ✓ Vérification Spark actif
  ✓ Publication événements avec session unique
  ✓ Mesure latence end-to-end
  ✓ Nettoyage automatique spécifique

Risque: FAIBLE (nettoyage automatique)


Script 2: Scalability Test
------------------------------------------------------------
Commande par défaut (analyse statique):
  python tests/scalability_test.py

Avec test de charge:
  python tests/scalability_test.py --enable-load-test

Actions par défaut:
  ✓ Lecture configuration Spark
  ✓ Lecture partitions Kafka (détection corrigée)
  ✓ Lecture statistiques container
  ✓ Identification limitations
  ✗ AUCUNE génération événements

Risque: AUCUN (lecture seule)


Script 3: Fault Tolerance Test
------------------------------------------------------------
Commande par défaut (tous tests désactivés):
  python tests/fault_tolerance_test.py

Activer test Spark:
  python tests/fault_tolerance_test.py --enable-spark-restart

Activer test MongoDB:
  python tests/fault_tolerance_test.py --enable-mongodb-test

Activer les deux:
  python tests/fault_tolerance_test.py --enable-spark-restart --enable-mongodb-test

Actions par défaut:
  ✗ Test Spark restart: DISABLED
  ✗ Test MongoDB: SKIPPED

Risque par défaut: AUCUN (tous tests désactivés)
Risque si activé: ÉLEVÉ (tests destructifs)


RÉSULTATS ET LOGS
================================================================================

Dossier:
  tests/results/

Fichiers générés:
  - performance_benchmark_YYYYMMDD_HHMMSS.json
  - scalability_analysis_YYYYMMDD_HHMMSS.json
  - fault_tolerance_test_YYYYMMDD_HHMMSS.json
  - FINAL_REPORT_YYYYMMDD_HHMMSS.json

Logs:
  - Logs console: stdout (logger ETL)
  - Logs fichier: logs/etl_*.log


VÉRIFICATION PRÉALABLE
================================================================================

Avant d'exécuter les tests, vérifier:

1. Containers actifs:
   docker ps | grep -E "(kafka|spark|mongo|redis)"

2. Spark Streaming actif:
   docker ps | grep spark-streaming
   
3. Topic Kafka créé:
   docker exec rh-bigdata-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

4. MongoDB accessible:
   docker exec -it rh-bigdata-mongodb mongosh -u admin -p mongodb_rh_2026

5. Redis accessible:
   docker exec -it rh-bigdata-redis redis-cli -a redis_rh_2026 PING


INTERPRÉTATION DES RÉSULTATS
================================================================================

Phase 1 - Performance:
------------------------------------------------------------
Métriques clés:
  - Kafka throughput: événements/sec
  - Spark latency: secondes (mean, P95, P99)
  - MongoDB write latency: millisecondes
  - Redis INCR latency: millisecondes

Valeurs attendues (environnement local):
  - Kafka: 50-200 événements/sec
  - Spark: 2-10 secondes (end-to-end)
  - MongoDB: 10-50 ms (write)
  - Redis: 1-5 ms (INCR)


Phase 2 - Scalabilité:
------------------------------------------------------------
Limitations identifiées:
  - Mode Spark local[*]: pas de workers séparés
  - Kafka: 3 partitions (limité)
  - Kafka: 1 broker (pas de cluster)
  - MongoDB: instance unique
  - Redis: instance unique

Recommandations:
  - Déployer Spark cluster (standalone/YARN)
  - Augmenter partitions Kafka (6-10)
  - Déployer Kafka cluster (3 brokers)
  - Déployer MongoDB replica set (3 nodes)
  - Déployer Redis cluster/sentinel (3 nodes)


Phase 3 - Tolérance aux Pannes:
------------------------------------------------------------
Test Spark restart:
  - Vérifier: aucun doublon après redémarrage
  - Vérifier: checkpoint préservé
  - Vérifier: streaming query reprend

Test MongoDB unavailability:
  - RTO: Recovery Time Objective (secondes)
  - Data loss: Pourcentage événements perdus
  - Statut: SUCCESS / PARTIAL / FAILED


DÉPANNAGE
================================================================================

Erreur: "Spark Streaming n'est pas actif"
------------------------------------------------------------
Solution:
  docker start rh-bigdata-spark-streaming
  # Attendre 30-45 secondes


Erreur: "Kafka non accessible"
------------------------------------------------------------
Solution:
  docker start rh-bigdata-kafka
  # Attendre 10 secondes


Erreur: "MongoDB connection failed"
------------------------------------------------------------
Solution:
  docker start rh-bigdata-mongodb
  # Attendre 15 secondes


Erreur: "Redis connection failed"
------------------------------------------------------------
Solution:
  docker start rh-bigdata-redis
  # Attendre 5 secondes


Erreur: "partition_count = N/A"
------------------------------------------------------------
Solution:
  ✓ CORRIGÉ dans scalability_test.py (lignes 88-170)
  Résultat attendu: 3 partitions


DOCUMENTATION TECHNIQUE
================================================================================

Fichiers de référence:
  - tests/VALIDATION_FINALE_CORRECTIONS.txt
    → Rapport complet des corrections appliquées
  
  - tests/KAFKA_PARTITION_FIX_DETAILS.txt
    → Détails correction détection partitions Kafka
  
  - tests/README_EXECUTION_TESTS.txt (ce fichier)
    → Guide d'exécution


CONTACT ET SUPPORT
================================================================================

En cas de problème:
  1. Vérifier les logs: logs/etl_*.log
  2. Vérifier containers: docker ps
  3. Vérifier résultats: tests/results/
  4. Consulter VALIDATION_FINALE_CORRECTIONS.txt


================================================================================
FIN DU GUIDE
================================================================================
