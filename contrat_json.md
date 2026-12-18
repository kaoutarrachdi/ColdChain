# Contrat JSON commun (topic MQTT `coldchain/<id_vehicule>/mesures` -> Kafka `temperature_transport`)

```json
{
  "msg_id": "V001-1717400000-0",
  "id_vehicule": "V001",
  "ts": "2026-01-15T08:30:00Z",
  "temperature": 3.8,
  "porte_ouverte": false,
  "groupe_froid_actif": true,
  "lat": 39.9842,
  "lon": 116.3191,
  "type_produit": "frais",
  "anciennete_jours": 1330
}
```

- Cle Kafka : `id_vehicule`
- Cle Hudi Silver (proposition) : `id_vehicule` + `ts` (precombine : `ts`)
- `anciennete_jours` : age du groupe froid (feature MLlib de l'Etudiant 2)
- `msg_id` sert a detecter les doublons
- `t_min` / `t_max` sont ajoutes en Silver (enrichissement par type_produit) : frais 0-4 C, surgele -25 a -18 C
