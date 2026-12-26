"""Simulateur de flotte : camions de livraison sur les axes routiers du Sénégal.

Chaque camion envoie sa position toutes les 2 s (topic « positions ») et confirme ses livraisons
(topic « livraisons »). Le flux contient volontairement des défauts réels, que le pipeline Spark
doit absorber : désordre, retards, doublons, messages invalides.

Le déplacement est accéléré (ACCEL : ×15 par défaut, ×60 dans docker-compose.yml) pour que les camions bougent visiblement sur
la carte ; les vitesses publiées restent réalistes (km/h) et les règles s'appliquent dessus.
Des scénarios suspects sont injectés à intervalle régulier : excès de vitesse, surchauffe,
arrêt prolongé, siphonnage de carburant, sortie de corridor, livraison suspecte.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import random
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s simulateur : %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:49092")
TRUCKS = int(os.getenv("TRUCKS", "150"))
PING_S = float(os.getenv("PING_S", "2"))
ACCEL = float(os.getenv("ACCEL", "15"))
SCENARIO_EVERY = float(os.getenv("SCENARIO_EVERY", "20"))
RESEAU = json.loads(Path(os.getenv("RESEAU", "/srv/referentiel/reseau.json")).read_text(encoding="utf-8"))

rng = random.Random()

PRENOMS = ["Mamadou", "Ousmane", "Cheikh", "Ibrahima", "Moussa", "Abdoulaye", "Modou", "Babacar", "Aliou",
           "Pape", "Serigne", "Lamine", "Aminata", "Fatou", "Awa", "Khady", "Mariama", "Seynabou"]
NOMS = ["Diop", "Ndiaye", "Fall", "Sow", "Ba", "Sy", "Gueye", "Diallo", "Faye", "Thiam", "Mbaye", "Sarr",
        "Kane", "Cisse", "Seck", "Niang", "Mbengue", "Diouf"]


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


class Route:
    def __init__(self, route_id: str, spec: dict) -> None:
        self.id = route_id
        self.codes = spec["etapes"]
        self.points = [(RESEAU["villes"][c]["lat"], RESEAU["villes"][c]["lon"]) for c in self.codes]
        self.cumul = [0.0]
        for (a, b), (c, d) in zip(self.points, self.points[1:]):
            self.cumul.append(self.cumul[-1] + haversine_km(a, b, c, d))
        self.length = self.cumul[-1]

    def locate(self, km: float, offset_km: float = 0.0) -> tuple[float, float]:
        """Position à `km` du départ ; `offset_km` décale perpendiculairement à la route (détour)."""
        km = max(0.0, min(km, self.length))
        i = max(0, min(len(self.points) - 2, next((k for k in range(1, len(self.cumul)) if self.cumul[k] >= km), 1) - 1))
        seg = self.cumul[i + 1] - self.cumul[i] or 1e-9
        t = (km - self.cumul[i]) / seg
        (la1, lo1), (la2, lo2) = self.points[i], self.points[i + 1]
        lat, lon = la1 + (la2 - la1) * t, lo1 + (lo2 - lo1) * t
        if offset_km:
            coslat = math.cos(math.radians(lat))
            dx, dy = (lo2 - lo1) * coslat, la2 - la1
            norm = math.hypot(dx, dy) or 1e-9
            px, py = -dy / norm, dx / norm               # vecteur perpendiculaire (unitaire, en degrés « km-équivalents »)
            lat += py * offset_km / 111.0
            lon += px * offset_km / (111.0 * coslat)
        return lat, lon


ROUTES = {rid: Route(rid, spec) for rid, spec in RESEAU["routes"].items()}
CITIES = [(v["lat"], v["lon"]) for v in RESEAU["villes"].values()]


def near_city(lat: float, lon: float, km: float = 4.0) -> bool:
    return any(haversine_km(lat, lon, a, b) < km for a, b in CITIES)


@dataclass
class Truck:
    id: str
    chauffeur: str
    route: Route
    forward: bool
    km: float
    fuel: float
    temp: float = 85.0
    cruise: float = 70.0
    mission_seq: int = 0
    mission_id: str = ""
    wait_until: float = 0.0
    scenario: str | None = None
    sc_start: float = 0.0
    sc_until: float = 0.0
    sc_offset: float = 0.0
    extra: dict = field(default_factory=dict)

    def new_mission(self) -> None:
        self.mission_seq += 1
        self.mission_id = f"M-{self.id}-{self.mission_seq:04d}"
        self.cruise = rng.uniform(58, 82)

    @property
    def destination(self) -> str:
        return self.route.codes[-1] if self.forward else self.route.codes[0]

    def remaining_km(self) -> float:
        return self.route.length - self.km if self.forward else self.km

    def position(self) -> tuple[float, float]:
        return self.route.locate(self.km, self.sc_offset)


def make_fleet() -> list[Truck]:
    fleet = []
    route_list = list(ROUTES.values())
    weights = [r.length for r in route_list]            # plus de camions sur les longues routes
    for n in range(1, TRUCKS + 1):
        route = rng.choices(route_list, weights)[0]
        t = Truck(
            id=f"SN-TRK-{n:03d}",
            chauffeur=f"{rng.choice(PRENOMS)} {rng.choice(NOMS)}",
            route=route, forward=rng.random() < 0.5,
            km=rng.uniform(0, route.length), fuel=rng.uniform(35, 95),
        )
        t.new_mission()
        fleet.append(t)
    return fleet


class Simulator:
    def __init__(self, producer: AIOKafkaProducer) -> None:
        self.p = producer
        self.fleet = make_fleet()
        self.sent = 0

    async def send(self, topic: str, msg: dict, key: str | None) -> None:
        await self.p.send(topic, json.dumps(msg).encode(), key=key.encode() if key else None)
        self.sent += 1

    async def emit_position(self, msg: dict) -> None:
        """Publie une position en injectant les défauts du monde réel."""
        r = rng.random()
        if r < 0.003:                                    # message invalide
            kind = rng.choice(["hors_zone", "vitesse", "camion", "carburant"])
            if kind == "hors_zone":
                msg["lat"], msg["lon"] = 0.0, 0.0
            elif kind == "vitesse":
                msg["vitesse_kmh"] = -5.0
            elif kind == "camion":
                msg.pop("camion_id")
            else:
                msg["carburant_pct"] = 140.0
        elif r < 0.006:                                  # très en retard (réseau mobile coupé puis rétabli)
            msg["event_ms"] -= rng.randint(60_000, 180_000)
        key = msg.get("camion_id")
        if rng.random() < 0.10:                          # désordre : envoyé un peu plus tard
            asyncio.get_running_loop().call_later(
                rng.uniform(0.5, 3.0), lambda: asyncio.ensure_future(self.send("positions", msg, key)))
        else:
            await self.send("positions", msg, key)
        if rng.random() < 0.02:                          # doublon : renvoi par l'application embarquée
            await self.send("positions", dict(msg), key)

    async def deliver(self, t: Truck, now_ms: int) -> None:
        await self.send("livraisons", {
            "msg_id": str(uuid.uuid4()), "mission_id": t.mission_id, "camion_id": t.id,
            "destination": t.destination, "event_ms": now_ms, "statut": "LIVRE",
        }, t.id)

    def step(self, t: Truck, now: float) -> float:
        """Avance le camion d'un pas ; renvoie la vitesse publiée."""
        sc = t.scenario if t.scenario and now < t.sc_until else None
        if t.scenario and not sc:
            t.scenario, t.sc_offset = None, 0.0
        if t.wait_until > now:                           # à quai au dépôt / chez le client
            t.temp += (75 - t.temp) * 0.1
            return 0.0
        speed = max(0.0, rng.gauss(t.cruise, 4))
        if sc in ("arret", "siphon"):
            speed = 0.0
            if sc == "siphon":
                elapsed = now - t.sc_start
                if 50 <= elapsed <= 90:
                    t.fuel -= 18 * PING_S / 40           # 18 points en 40 s
        elif sc == "vitesse":
            speed = rng.uniform(105, 118)
        elif sc == "detour":
            elapsed, total = now - t.sc_start, t.sc_until - t.sc_start
            t.sc_offset = 15.0 * min(1.0, elapsed / 40, (total - elapsed) / 40)
        t.temp = rng.uniform(108, 118) if sc == "surchauffe" else t.temp + (rng.uniform(82, 94) - t.temp) * 0.2
        if speed > 0:
            step_km = speed * PING_S / 3600 * ACCEL
            t.km += step_km if t.forward else -step_km
            t.fuel = max(3.0, t.fuel - step_km * 0.02)
        return speed

    async def tick(self) -> None:
        now = time.time()
        now_ms = int(now * 1000)
        for t in self.fleet:
            if t.wait_until and t.wait_until <= now:     # fin de l'attente : nouvelle mission en sens inverse
                t.wait_until = 0.0
                t.forward = not t.forward
                t.new_mission()
            speed = self.step(t, now)
            if t.wait_until == 0.0 and t.remaining_km() <= 0.05:   # arrivé à destination
                t.km = t.route.length if t.forward else 0.0
                t.wait_until = now + rng.uniform(20, 60)
                if RESEAU["villes"][t.destination].get("depot"):
                    t.fuel = rng.uniform(90, 100)
                await self.deliver(t, now_ms)
                speed = 0.0
            lat, lon = t.position()
            await self.emit_position({
                "msg_id": str(uuid.uuid4()), "camion_id": t.id, "chauffeur": t.chauffeur,
                "mission_id": t.mission_id, "route_id": t.route.id, "event_ms": now_ms,
                "lat": round(lat, 5), "lon": round(lon, 5), "vitesse_kmh": round(speed, 1),
                "carburant_pct": round(t.fuel, 1), "temp_moteur_c": round(t.temp, 1),
            })

    async def scenario(self) -> None:
        now = time.time()
        candidates = [t for t in self.fleet if not t.scenario and not t.wait_until and t.remaining_km() > 30]
        if not candidates:
            return
        kind = rng.choice(["vitesse", "surchauffe", "arret", "siphon", "detour", "livraison_suspecte"])
        if kind in ("arret", "siphon"):                   # arrêt en rase campagne, loin de toute ville
            candidates = [t for t in candidates if not near_city(*t.position(), km=8)]
            if not candidates:
                return
        t = rng.choice(candidates)
        if kind == "livraison_suspecte":
            await self.deliver(t, int(now * 1000))       # confirmée alors que le camion est encore loin
            log.info("Scénario livraison suspecte : %s (mission %s, encore %.0f km)", t.id, t.mission_id, t.remaining_km())
            return
        duration = {"vitesse": 90, "surchauffe": 45, "arret": 150, "siphon": 150, "detour": 150}[kind]
        t.scenario, t.sc_start, t.sc_until = kind, now, now + duration
        log.info("Scénario %s : %s sur %s pendant %d s", kind, t.id, t.route.id, duration)

    async def run(self) -> None:
        log.info("%d camions sur %d routes, une position toutes les %.0f s, déplacement ×%.0f",
                 len(self.fleet), len(ROUTES), PING_S, ACCEL)
        next_sc = time.time() + SCENARIO_EVERY
        last_report = time.time()
        while True:
            start = time.time()
            await self.tick()
            if SCENARIO_EVERY > 0 and time.time() >= next_sc:
                await self.scenario()
                next_sc = time.time() + SCENARIO_EVERY
            if time.time() - last_report > 60:
                log.info("%d messages envoyés", self.sent)
                last_report = time.time()
            await asyncio.sleep(max(0.0, PING_S - (time.time() - start)))


async def main() -> None:
    while True:
        producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", linger_ms=20, enable_idempotence=True)
        try:
            await producer.start()
            break
        except KafkaConnectionError as exc:
            log.warning("Kafka indisponible (%s), nouvel essai dans 3 s", exc)
            await asyncio.sleep(3)
    try:
        await Simulator(producer).run()
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
