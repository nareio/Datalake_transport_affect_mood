"""
Couche de stockage abstraite.
Utilisation : save(data, layer, group, entity, date, filename)
Passe de local → MinIO en changeant STORAGE_BACKEND dans les variables d'env.
"""
import json
import os
from pathlib import Path
from datetime import datetime, timezone

STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "local")
DATA_ROOT = Path(os.getenv("DATA_ROOT", "data"))


def _local_path(layer: str, group: str, entity: str, date: str) -> Path:
    return DATA_ROOT / layer / group / entity / date


def save(
    data: dict | list,
    layer: str,
    group: str,
    entity: str,
    date: str,
    filename: str | None = None,
) -> str:
    """
    Enregistre `data` (dict ou list) en JSON dans :
        data/<layer>/<group>/<entity>/<date>/<filename>.json

    - layer   : "raw" | "formatted" | "usage"
    - group   : "prim" | "bluesky"
    - entity  : "disruptions" | "posts" | ...
    - date    : "YYYY-MM-DD"
    - filename: si None, horodatage UTC "HHMMSS" automatique

    Retourne le chemin du fichier créé.
    Idempotent : si le fichier existe déjà avec le même nom, il est écrasé.
    """
    if STORAGE_BACKEND == "local":
        return _save_local(data, layer, group, entity, date, filename)
    elif STORAGE_BACKEND == "minio":
        return _save_minio(data, layer, group, entity, date, filename)
    else:
        raise ValueError(f"STORAGE_BACKEND inconnu : {STORAGE_BACKEND}")


def _save_local(data, layer, group, entity, date, filename):
    folder = _local_path(layer, group, entity, date)
    folder.mkdir(parents=True, exist_ok=True)

    if filename is None:
        ts = datetime.now(timezone.utc).strftime("%H%M%S")
        filename = f"{date.replace('-', '')}_{ts}"

    if not filename.endswith(".json"):
        filename += ".json"

    path = folder / filename
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    return str(path)


def _save_minio(data, layer, group, entity, date, filename):
    # Bonus MinIO — à implémenter si le temps le permet
    try:
        from minio import Minio
    except ImportError:
        raise ImportError("minio non installé : pip install minio")

    client = Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ACCESS_KEY"],
        secret_key=os.environ["MINIO_SECRET_KEY"],
        secure=False,
    )
    bucket = os.getenv("MINIO_BUCKET", "datalake")
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    if filename is None:
        ts = datetime.now(timezone.utc).strftime("%H%M%S")
        filename = f"{date.replace('-', '')}_{ts}"
    if not filename.endswith(".json"):
        filename += ".json"

    object_name = f"{layer}/{group}/{entity}/{date}/{filename}"
    payload = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")

    import io
    client.put_object(bucket, object_name, io.BytesIO(payload), len(payload), content_type="application/json")
    return f"s3://{bucket}/{object_name}"


def list_files(layer: str, group: str, entity: str, date: str) -> list[str]:
    """Liste les fichiers JSON dans une partition donnée (backend local)."""
    folder = _local_path(layer, group, entity, date)
    if not folder.exists():
        return []
    return sorted(str(p) for p in folder.glob("*.json"))
