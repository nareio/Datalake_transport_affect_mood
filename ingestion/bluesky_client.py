"""
Client API Bluesky (AT Protocol).
Endpoint : app.bsky.feed.searchPosts (authentifié via App Password).
Doc : https://docs.bsky.app/docs/api/app-bsky-feed-search-posts

Collecte les posts mentionnant les lignes de transport franciliennes.
RGPD : les DID/handles des auteurs sont supprimés dès l'ingestion.
Seuls texte + date sont conservés.
"""
import os
import hashlib
import logging
from datetime import datetime, timezone

import requests

from storage.store import save

logger = logging.getLogger(__name__)

BSKY_BASE_URL = "https://public.api.bsky.app/xrpc"
AUTH_URL = "https://bsky.social/xrpc/com.atproto.server.createSession"

# Lignes de transport franciliennes à surveiller
TRANSIT_QUERIES = [
    # Noms officiels des lignes
    "RER A", "RER B", "RER C", "RER D", "RER E",
    "ligne 1", "ligne 2", "ligne 3", "ligne 4", "ligne 5",
    "ligne 6", "ligne 7", "ligne 8", "ligne 9", "ligne 10",
    "ligne 11", "ligne 12", "ligne 13", "ligne 14",
    "Transilien",
    # Langage naturel : ancré avec un mot transport pour éviter le bruit
    "retard RER", "retard métro", "retard RATP", "retard Transilien",
    "perturbation RER", "perturbation métro", "perturbation RATP",
    "galère RATP", "galère RER", "galère métro",
    "incident RATP", "incident RER",
    "supprimé RATP", "supprimé RER",
    # Hashtags fréquents
    "#RERB", "#RERA", "#RATP", "#Transilien",
    # Gares névralgiques avec contexte transport
    "Gare du Nord RATP", "Châtelet retard", "La Défense métro",
]

# Nombre de posts maximum par requête (limite API : 100)
POSTS_PER_QUERY = 50


def _get_access_token() -> str:
    """Authentification Bluesky via App Password (OAuth simplifié)."""
    handle = os.environ.get("BSKY_HANDLE")
    app_password = os.environ.get("BSKY_APP_PASSWORD")
    if not handle or not app_password:
        raise EnvironmentError("Variables BSKY_HANDLE et/ou BSKY_APP_PASSWORD manquantes.")

    resp = requests.post(
        AUTH_URL,
        json={"identifier": handle, "password": app_password},
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()["accessJwt"]


def _pseudonymize_post(post: dict) -> dict:
    """
    Supprime toute donnée identifiante (DID, handle, avatar).
    Conserve : texte, date, langs, nombre de likes/reposts.
    Conformité RGPD : pseudonymisation dès l'ingestion (couche raw).
    """
    record = post.get("record", {})
    author = post.get("author", {})

    # Hash irréversible du DID pour garder un identifiant stable mais anonyme
    did = author.get("did", "")
    pseudo_id = hashlib.sha256(did.encode()).hexdigest()[:16] if did else None

    return {
        "pseudo_author_id": pseudo_id,
        "text": record.get("text", ""),
        "created_at": record.get("createdAt"),
        "langs": record.get("langs", []),
        "like_count": post.get("likeCount", 0),
        "repost_count": post.get("repostCount", 0),
        "reply_count": post.get("replyCount", 0),
        "uri": post.get("uri"),  # identifiant du post (non personnel)
    }


def fetch_posts_for_query(query: str, token: str, limit: int = POSTS_PER_QUERY) -> list[dict]:
    """
    Recherche les posts Bluesky correspondant à `query`.
    Retourne une liste de posts pseudonymisés.
    """
    url = f"{BSKY_BASE_URL}/app.bsky.feed.searchPosts"
    headers = {"Authorization": f"Bearer {token}"}
    params = {
        "q": query,
        "limit": limit,
        "lang": "fr",
        "sort": "latest",
    }
    resp = requests.get(url, headers=headers, params=params, timeout=30)
    resp.raise_for_status()

    posts = resp.json().get("posts", [])
    return [_pseudonymize_post(p) for p in posts]


def ingest_posts(logical_date: str) -> str:
    """
    Collecte les posts pour toutes les requêtes de transit et les stocke en raw.
    - logical_date : "YYYY-MM-DD"
    - Retourne le chemin du fichier sauvegardé.
    """
    now_utc = datetime.now(timezone.utc)
    logger.info("Ingestion Bluesky posts — logical_date=%s, utc=%s", logical_date, now_utc.isoformat())

    token = _get_access_token()

    all_posts = []
    for query in TRANSIT_QUERIES:
        try:
            posts = fetch_posts_for_query(query, token)
            for p in posts:
                p["_query"] = query  # tag pour savoir quelle requête a produit ce post
            all_posts.extend(posts)
            logger.debug("Query '%s' → %d posts", query, len(posts))
        except requests.HTTPError as e:
            logger.warning("Erreur pour la requête '%s' : %s", query, e)

    # Déduplications par uri (un post peut apparaître dans plusieurs requêtes)
    seen = set()
    deduped = []
    for p in all_posts:
        uri = p.get("uri")
        if uri and uri not in seen:
            seen.add(uri)
            deduped.append(p)
        elif not uri:
            deduped.append(p)

    envelope = {
        "_meta": {
            "source": "bluesky",
            "entity": "posts",
            "ingested_at": now_utc.isoformat(),
            "logical_date": logical_date,
            "queries": TRANSIT_QUERIES,
            "total_posts_before_dedup": len(all_posts),
            "total_posts_after_dedup": len(deduped),
        },
        "data": deduped,
    }

    filename = f"posts_{now_utc.strftime('%H%M%S')}"
    path = save(envelope, layer="raw", group="bluesky", entity="posts", date=logical_date, filename=filename)
    logger.info("Sauvegardé : %s (%d posts)", path, len(deduped))
    return path


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO)
    date_arg = sys.argv[1] if len(sys.argv) > 1 else datetime.now(timezone.utc).strftime("%Y-%m-%d")
    print(ingest_posts(date_arg))
