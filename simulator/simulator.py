#!/usr/bin/env python3
"""
Simulateur de flotte frigorifique (projet ISSE-15, Chaine du froid connectee).

- Temperature : modele thermique physique (groupe froid + pertes ambiantes + ouverture de porte)
- Scenarios reproductibles (--seed) : normal, porte_longue, panne_groupe, derive_puis_panne
- GPS : rejeu des trajectoires GeoLife (--geolife-dir) ou marche aleatoire en repli
- Defauts de donnees : doublons, valeurs aberrantes, messages en retard
- Verite terrain : chaque incident injecte est ecrit dans --truth (pour valider les tables Gold)

Exemples :
  python simulator.py --vehicules 4 --geolife-dir ./Geolife_Data     # temps reel vers MQTT
  python simulator.py --vehicules 8 --no-sleep --duration-h 48 --out historique.jsonl   # historique rapide (backfill)
"""
import argparse, glob, json, math, os, random, sys, time
from datetime import datetime, timedelta, timezone

PRODUITS = {
    "frais":   {"sp": 2.0,   "tmin": 0.0,   "tmax": 4.0},
    "surgele": {"sp": -21.0, "tmin": -25.0, "tmax": -18.0},
}
KC, KA, KD = 0.08, 0.002, 0.015     # refroidissement, pertes isolation, porte ouverte (par pas)
SCENARIOS = ["normal", "porte_longue", "panne_groupe", "derive_puis_panne"]


# ---------------------------------------------------------------- trajectoires
def charger_geolife(racine, nb, step, rnd, min_pts=60):
    """Lit des fichiers .plt GeoLife, les sous-echantillonne a ~1 point / `step` secondes."""
    fichiers = sorted(glob.glob(os.path.join(racine, "**", "*.plt"), recursive=True))
    rnd.shuffle(fichiers)
    traces = []
    for f in fichiers:
        try:
            with open(f, encoding="utf-8", errors="ignore") as fh:
                lignes = fh.read().splitlines()[6:]          # 6 lignes d'en-tete GeoLife
            pts, dernier = [], None
            for l in lignes:
                p = l.split(",")
                t = datetime.strptime(p[5] + " " + p[6], "%Y-%m-%d %H:%M:%S")
                if dernier is None or (t - dernier).total_seconds() >= step:
                    pts.append((float(p[0]), float(p[1])))
                    dernier = t
            if len(pts) >= min_pts:
                traces.append(pts)
        except Exception:
            continue
        if len(traces) >= nb:
            break
    return traces


def trace_synthetique(rnd, n=2000):
    lat, lon, cap = 39.98 + rnd.uniform(-.05, .05), 116.32 + rnd.uniform(-.05, .05), rnd.uniform(0, 6.28)
    pts = []
    for _ in range(n):
        cap += rnd.gauss(0, 0.15)
        lat += 0.0004 * math.cos(cap); lon += 0.0004 * math.sin(cap)
        pts.append((lat, lon))
    return pts


# ---------------------------------------------------------------- vehicule
class Vehicule:
    def __init__(self, i, scenario, trace, rnd, seed=0, cycle_steps=0):
        self.vid = f"V{i + 1:03d}"
        self.scenario = scenario
        self.produit = "frais" if i % 2 == 0 else "surgele"
        self.p = PRODUITS[self.produit]
        self.T = self.p["sp"]
        self.trace = trace
        self.n = 0
        self.liv = 0   # pas restants de livraison (porte ouverte courte)
        self.anciennete = rnd.randint(1800, 2800) if scenario == "derive_puis_panne" else rnd.randint(100, 2200)
        self.seed, self.cs, self._cache = seed, cycle_steps, {}
        self._base = None
        self.events = []
        if scenario == "porte_longue":
            d = rnd.randint(100, 300)
            self.events = [{"type": "porte_longue", "start": d, "end": d + rnd.randint(24, 45)},
                           {"type": "porte_longue", "start": d + 400, "end": d + 400 + rnd.randint(48, 90)}]
        elif scenario == "panne_groupe":
            d = rnd.randint(150, 400)
            self.events = [{"type": "panne_groupe", "start": d, "end": d + rnd.randint(120, 300)}]
        elif scenario == "derive_puis_panne":
            d = rnd.randint(60, 150)
            derive_duration = rnd.randint(360, 600)
            failure_duration = rnd.randint(120, 300)
            self.events = [{"type": "derive", "start": d, "end": d + derive_duration},
                           {"type": "panne_groupe", "start": d + derive_duration, "end": d + derive_duration + failure_duration}]
        self._base = list(self.events)

    def _gen_events(self, rnd):
        """Evenements du scenario, en pas relatifs au debut d'un cycle."""
        self.events = []
        if self.scenario == "porte_longue":
            d = rnd.randint(100, 300)
            self.events = [{"type": "porte_longue", "start": d, "end": d + rnd.randint(24, 45)},
                           {"type": "porte_longue", "start": d + 400, "end": d + 400 + rnd.randint(48, 90)}]
        elif self.scenario == "panne_groupe":
            d = rnd.randint(150, 400)
            self.events = [{"type": "panne_groupe", "start": d, "end": d + rnd.randint(120, 300)}]
        elif self.scenario == "derive_puis_panne":
            d = rnd.randint(60, 150)
            derive_duration = rnd.randint(360, 600)
            failure_duration = rnd.randint(120, 300)
            self.events = [{"type": "derive", "start": d, "end": d + derive_duration},
                           {"type": "panne_groupe", "start": d + derive_duration, "end": d + derive_duration + failure_duration}]
        return self.events

    def events_at(self, k):
        """Evenements du cycle contenant le pas k (cycle 0 = comportement historique ; cs=0 : un seul cycle)."""
        c = k // self.cs if self.cs else 0
        if c not in self._cache:
            rel = self._base if c == 0 else self._gen_events(random.Random(f"{self.seed}-{self.vid}-{c}"))
            off = c * self.cs
            self._cache[c] = [dict(e, start=e["start"] + off, end=e["end"] + off) for e in rel]
        return self._cache[c]

    def position(self, k):
        n = len(self.trace)
        c = max(1, 2 * n - 2)                 # aller-retour pour eviter les teleportations
        j = k % c
        return self.trace[j if j < n else c - j]

    def pas(self, k, ts, tamb, rnd):
        kc, panne, porte = KC, False, False
        for ev in self.events_at(k):
            if ev["start"] <= k < ev["end"]:
                if ev["type"] == "porte_longue": porte = True
                elif ev["type"] == "panne_groupe": panne = True; kc = 0.0
                elif ev["type"] == "derive":
                    kc = KC * (1 - 0.75 * (k - ev["start"]) / (ev["end"] - ev["start"]))
        if self.liv == 0 and rnd.random() < 0.005:
            self.liv = rnd.randint(2, 3)
        if self.liv > 0:
            porte = True; self.liv -= 1
        dT = kc * (self.p["sp"] - self.T) + KA * (tamb - self.T) + (KD * (tamb - self.T) if porte else 0.0)
        self.T += dT + rnd.gauss(0, 0.03)
        lat, lon = self.position(k)
        msg = {"msg_id": f"{self.vid}-{int(ts.timestamp())}-{self.n}", "id_vehicule": self.vid,
               "ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
               "temperature": round(self.T + rnd.gauss(0, 0.1), 2),
               "porte_ouverte": porte, "groupe_froid_actif": not panne,
               "lat": round(lat, 5), "lon": round(lon, 5),
               "type_produit": self.produit, "anciennete_jours": self.anciennete}
        self.n += 1
        return msg


def temp_ambiante(ts):
    h = ts.hour + ts.minute / 60
    return 18 + 8 * math.sin(2 * math.pi * (h - 9) / 24)


# ---------------------------------------------------------------- main
def main():
    a = argparse.ArgumentParser()
    a.add_argument("--vehicules", type=int, default=4)
    a.add_argument("--seed", type=int, default=42)
    a.add_argument("--step", type=int, default=30, help="secondes simulees entre deux mesures")
    a.add_argument("--speed", type=float, default=30, help="secondes simulees par seconde reelle (30 => 1 mesure/s)")
    a.add_argument("--no-sleep", action="store_true", help="genere le plus vite possible (historique/backfill)")
    a.add_argument("--duration-h", type=float, default=0, help="duree simulee (0 = infini)")
    a.add_argument("--start", default="", help="debut simule ISO, ex 2026-01-15T06:00:00Z (defaut: maintenant)")
    a.add_argument("--geolife-dir", default="", help="dossier Data de GeoLife")
    a.add_argument("--mqtt-host", default="localhost")
    a.add_argument("--out", default="", help="ecrit en JSONL au lieu de MQTT ('-' = stdout)")
    a.add_argument("--truth", default="verite_terrain.jsonl")
    a.add_argument("--cycle-h", type=float, default=0, help="repete les incidents tous les N heures simulees (0 = une seule fois)")
    a.add_argument("--dup-rate", type=float, default=0.02)
    a.add_argument("--outlier-rate", type=float, default=0.005)
    a.add_argument("--late-rate", type=float, default=0.02)
    a = a.parse_args()

    rnd = random.Random(a.seed)
    traces = charger_geolife(a.geolife_dir, a.vehicules, a.step, rnd) if a.geolife_dir else []
    print(f"[sim] trajectoires GeoLife chargees : {len(traces)}/{a.vehicules}"
          f"{' (le reste en synthetique)' if len(traces) < a.vehicules else ''}", file=sys.stderr)
    cs = int(a.cycle_h * 3600 / a.step) if a.cycle_h else 0
    flotte = [Vehicule(i, SCENARIOS[i % len(SCENARIOS)],
                       traces[i] if i < len(traces) else trace_synthetique(rnd), rnd, a.seed, cs)
              for i in range(a.vehicules)]
    for v in flotte:
        print(f"[sim] {v.vid} produit={v.produit:7s} scenario={v.scenario}", file=sys.stderr)

    if a.out == "-": sink = lambda t, p: print(p)
    elif a.out:
        fout = open(a.out, "w", encoding="utf-8"); sink = lambda t, p: fout.write(p + "\n")
    else:
        import paho.mqtt.client as mqtt
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2); c.connect(a.mqtt_host, int(__import__("os").getenv("MQTT_PORT", "1883")))
        sink = lambda t, p: c.publish(t, p, qos=1)

    truth = open(a.truth, "w", encoding="utf-8")
    t0 = (datetime.strptime(a.start, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) if a.start
          else datetime.now(timezone.utc).replace(microsecond=0))
    total = int(a.duration_h * 3600 / a.step) if a.duration_h else None
    retard, k = [], 0                                           # messages en retard (k_sortie, topic, payload)

    try:
        while total is None or k < total:
            ts = t0 + timedelta(seconds=k * a.step)
            tamb = temp_ambiante(ts)
            for v in flotte:
                for ev in v.events_at(k):
                    for bord in ("start", "end"):
                        if ev[bord] == k:
                            truth.write(json.dumps({"id_vehicule": v.vid, "evenement": ev["type"],
                                                    "phase": "debut" if bord == "start" else "fin",
                                                    "ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ")}) + "\n")
                            truth.flush()
                m = v.pas(k, ts, tamb, rnd)
                if rnd.random() < a.outlier_rate:
                    m["temperature"] = rnd.choice([-99.0, 85.0, 999.0])
                topic, payload = f"coldchain/{v.vid}/mesures", json.dumps(m)
                if rnd.random() < a.late_rate:
                    retard.append((k + rnd.randint(3, 10), topic, payload))
                else:
                    sink(topic, payload)
                if rnd.random() < a.dup_rate:
                    sink(topic, payload)
            for r in [r for r in retard if r[0] <= k]:
                sink(r[1], r[2]); retard.remove(r)
            k += 1
            if not a.no_sleep:
                time.sleep(a.step / a.speed)
    except KeyboardInterrupt:
        pass
    truth.flush()


if __name__ == "__main__":
    main()