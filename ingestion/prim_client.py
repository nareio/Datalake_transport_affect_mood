"""
Client API PRIM (Île-de-France Mobilités).
Endpoint : Messages Info Trafic – requête globale (perturbations en cours).
Doc : https://prim.iledefrance-mobilites.fr/fr/apis/idfm-ivts-info_trafic

Fréquence : toutes les ~5 min (perturbations temps réel, pas d'historique).
Chaque appel est stocké séparément avec un horodatage dans le nom de fichier.
"""
import os
import logging
from datetime import datetime, timezone

import requests

from storage.store import save

logger = logging.getLogger(__name__)

PRIM_BASE_URL = "https://prim.iledefrance-mobilites.fr/marketplace/disruptions_bulk"
DISRUPTIONS_PATH = "/disruptions/v2"


def _get_headers() -> dict:
    token = os.environ.get("PRIM_API_KEY")
    if not token:
        raise EnvironmentError("Variable d'environnement PRIM_API_KEY manquante.")
    # Le swagger impose le nom "apikey" en minuscule
    return {"apikey": token, "Accept": "application/json"}


def fetch_disruptions() -> dict:
    """
    Appelle l'API PRIM et retourne les perturbations en cours sous forme de dict.
    Lève une exception si le statut HTTP n'est pas 200.
    Quota : 1000 req/jour → appel toutes les 5 min = 288/jour, dans les limites.
    """
    url = f"{PRIM_BASE_URL}{DISRUPTIONS_PATH}"
    response = requests.get(url, headers=_get_headers(), timeout=30)
    response.raise_for_status()
    return response.json()


def ingest_disruptions(logical_date: str) -> str:
    """
    Collecte les perturbations PRIM et les stocke en raw.
    - logical_date : "YYYY-MM-DD" (date logique Airflow, au format UTC)
    - Retourne le chemin du fichier sauvegardé.

    La réponse brute est enrichie avec des métadonnées d'ingestion
    (timestamp, source, version) avant stockage.
    """
    now_utc = datetime.now(timezone.utc)
    logger.info("Ingestion PRIM disruptions — logical_date=%s, utc=%s", logical_date, now_utc.isoformat())

    raw = fetch_disruptions()

    envelope = {
        "_meta": {
            "source": "prim",
            "entity": "disruptions",
            "ingested_at": now_utc.isoformat(),
            "logical_date": logical_date,
        },
        "data": raw,
    }

    filename = f"disruptions_{now_utc.strftime('%H%M%S')}"
    path = save(envelope, layer="raw", group="prim", entity="disruptions", date=logical_date, filename=filename)
    logger.info("Sauvegardé : %s", path)
    return path


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO)
    date_arg = sys.argv[1] if len(sys.argv) > 1 else datetime.now(timezone.utc).strftime("%Y-%m-%d")
    print(ingest_disruptions(date_arg))
