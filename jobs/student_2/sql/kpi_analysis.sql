-- Taux de conformité quotidien moyen
SELECT date, avg(taux_conformite) AS taux_conformite_moyen,
       sum(nombre_mesures) AS nombre_mesures,
       sum(nombre_incidents) AS nombre_incidents
FROM gold_kpi_quotidien
GROUP BY date
ORDER BY date;

-- Évolution des températures par véhicule
SELECT date, id_vehicule, temperature_moyenne,
       temperature_min, temperature_max
FROM gold_kpi_quotidien
ORDER BY id_vehicule, date;

-- Température moyenne et exposition hors plage
SELECT id_vehicule,
       avg(temperature_moyenne) AS temperature_moyenne,
       sum(duree_depassements_secondes) AS duree_depassements_secondes,
       avg(taux_conformite) AS taux_conformite
FROM gold_kpi_quotidien
GROUP BY id_vehicule
ORDER BY duree_depassements_secondes DESC;
