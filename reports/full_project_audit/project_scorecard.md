# Project Scorecard

| Domaine | Score | Justification |
|---|---:|---|
| Architecture globale | 72/100 | Flux medallion réel et séparation des responsabilités; API/dashboard absents. |
| Ingestion des données | 68/100 | Kafka/MQTT/Bronze présents et historiques validés; ancien Bronze en échec observé. |
| Bronze/Silver/Gold | 82/100 | Hudi, partitions, upserts et audits réels confirmés. |
| Qualité des données | 75/100 | Contrôles Silver solides; durées KPI/stream par pas fixes nécessitant amélioration. |
| Machine Learning | 55/100 | Pipeline anti-fuite correct et Hudi; test final une classe, aucun meilleur modèle sauvegardé prouvé. |
| MinIO | 85/100 | Buckets, tables, checkpoints et modèles persistas; crédentials par défaut seulement pour labo. |
| Docker | 58/100 | Services démarrent mais pas de healthcheck/restart/resources/Spark UI. |
| Backend/API | 10/100 | Aucun backend implémenté. |
| Dashboard | 5/100 | Aucun frontend/Grafana implémenté. |
| Intégration globale | 55/100 | Étudiants 1/2 intégrés partiellement; Étudiant 3 absent. |
| Tests/fiabilité | 64/100 | Beaucoup d’audits réels; plusieurs tests bout en bout non exécutés dans cette passe. |
| Documentation | 78/100 | README, guides, rapports et contrats nombreux; architecture réelle Excel à signaler comme partielle. |
| **Maturité globale** | **62/100** | Projet de démonstration Big Data solide sur les données; incomplet pour stack finale. |

## Critères principaux

- Architecture: séparation Bronze/Silver/Gold réelle.
- Ingestion: logs, jobs Kafka/Spark présents.
- ML: donnée limitée et test final sans panne.
- Dashboard: aucune implémentation vérifiable.
- Infrastructure: Compose fonctionnel sans robuste orchestration.
