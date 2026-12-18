-- Incidents par véhicule
SELECT id_vehicule, type_incident, count(*) AS nombre_incidents,
       sum(duree_incident) AS duree_totale_secondes
FROM gold_incidents_trajet
GROUP BY id_vehicule, type_incident
ORDER BY nombre_incidents DESC;

-- Incidents par journée
SELECT date_format(date_debut, 'yyyy-MM-dd') AS jour,
       type_incident, count(*) AS nombre_incidents
FROM gold_incidents_trajet
GROUP BY date_format(date_debut, 'yyyy-MM-dd'), type_incident
ORDER BY jour, type_incident;

-- Durée moyenne des dépassements
SELECT avg(duree_incident) AS duree_moyenne_secondes
FROM gold_incidents_trajet
WHERE type_incident = 'temperature_hors_plage';

-- Véhicules les plus exposés
SELECT id_vehicule, count(*) AS nombre_incidents,
       sum(duree_incident) AS duree_totale_secondes
FROM gold_incidents_trajet
GROUP BY id_vehicule
ORDER BY nombre_incidents DESC, duree_totale_secondes DESC;
