-- Risques de panne par véhicule et date
SELECT id_vehicule, date_prediction, score_risque,
       classe_predite, niveau_risque, version_modele
FROM gold_risque_panne
ORDER BY date_prediction, score_risque DESC;

-- Comparaison incidents réels/pannés et prédictions
SELECT r.id_vehicule, r.date_prediction,
       r.score_risque, r.classe_predite,
       count(i.incident_id) AS nombre_incidents_reels
FROM gold_risque_panne r
LEFT JOIN gold_incidents_trajet i
  ON i.id_vehicule = r.id_vehicule
 AND date_format(i.date_debut, 'yyyy-MM-dd') = r.date_prediction
GROUP BY r.id_vehicule, r.date_prediction, r.score_risque, r.classe_predite
ORDER BY r.date_prediction, r.score_risque DESC;
