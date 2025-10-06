import os
import json
from datetime import datetime, timezone

import firebase_admin
from firebase_admin import credentials, firestore
from google.api_core import exceptions as gexc
from dotenv import load_dotenv

# Load env vars (ensure FIREBASE_SERVICE_ACCOUNT is set)
load_dotenv()

# Initialize Firebase Admin once per process
if not firebase_admin._apps:
    service_account_info = json.loads(os.environ["FIREBASE_SERVICE_ACCOUNT"])
    cred = credentials.Certificate(service_account_info)
    firebase_admin.initialize_app(cred)

db = firestore.client()


def saveHit(hit_data: dict, user_id: str):
    """
    Save a user hit in the hierarchical model:
        users/{uid}/hits/{autoId}
    Also mirrors to flat 'hits' collection with same doc ID.
    """
    default_fields = {
        "videoUrl": "",
        "videoTitle": "",
        "thumbnail": "",
        "actionType": "",
        "analysis": None,
        "summary": None,
        "recommended": None,
        "spam_results": None,
        "video1": None,
        "video2": None,
        "examples": None,
        "recommendation": None,
    }

    # Epoch seconds for frontend consistency
    epoch_seconds = int(datetime.now(timezone.utc).timestamp())
    data = {**default_fields, **hit_data, "userId": user_id, "timestamp": epoch_seconds}

    try:
        # Create new doc with auto ID in user-specific subcollection
        user_hits = db.collection("users").document(user_id).collection("hits")
        doc_ref = user_hits.document()
        doc_ref.set(data)

        # Mirror with same doc ID in legacy flat collection
        db.collection("hits").document(doc_ref.id).set(data)

        print(f"[Firebase] Hit saved for {user_id} (action: {data['actionType']})")
        return doc_ref.id
    except gexc.GoogleAPICallError as e:
        print(f"[Firebase] API error while saving hit for {user_id}: {e}")
    except Exception as e:
        print(f"[Firebase] Unexpected error saving hit for {user_id}: {e}")
    return None


def fetchHits(user_id: str):
    """
    Fetch all hits for a specific user.
    Prefer hierarchical model, fallback to legacy if empty.
    """
    results = []
    try:
        user_hits = db.collection("users").document(user_id).collection("hits")
        docs = list(user_hits.stream())

        if docs:
            results = [{"id": d.id, **_normalize_timestamp(d.to_dict())} for d in docs]
        else:
            legacy_query = db.collection("hits").where("userId", "==", user_id)
            legacy_docs = legacy_query.stream()
            results = [{"id": d.id, **_normalize_timestamp(d.to_dict())} for d in legacy_docs]

    except gexc.GoogleAPICallError as e:
        print(f"[Firebase] API error fetching hits for {user_id}: {e}")
    except Exception as e:
        print(f"[Firebase] Unexpected error fetching hits for {user_id}: {e}")
    return results


def migrate_legacy_hits(user_id: str):
    """
    Copy flat hits for a user into new subcollection.
    Idempotent: skips docs already present in new model.
    Uses batch writes for efficiency.
    """
    try:
        new_coll = db.collection("users").document(user_id).collection("hits")
        existing_new_ids = {d.id for d in new_coll.stream()}

        legacy_query = db.collection("hits").where("userId", "==", user_id)
        batch = db.batch()
        write_count = 0

        for doc in legacy_query.stream():
            if doc.id in existing_new_ids:
                continue

            doc_dict = doc.to_dict()

            # Convert datetime to epoch if needed
            if isinstance(doc_dict.get("timestamp"), datetime):
                doc_dict["timestamp"] = int(doc_dict["timestamp"].replace(tzinfo=timezone.utc).timestamp())

            batch.set(new_coll.document(doc.id), doc_dict)
            write_count += 1

            # Firestore batch limit = 500 writes
            if write_count == 500:
                batch.commit()
                batch = db.batch()
                write_count = 0

        if write_count > 0:
            batch.commit()

        print(f"[Firebase] Migration complete for {user_id}")
    except gexc.GoogleAPICallError as e:
        print(f"[Firebase] API error during migration for {user_id}: {e}")
    except Exception as e:
        print(f"[Firebase] Unexpected migration error for {user_id}: {e}")


def _normalize_timestamp(doc: dict):
    """
    Convert timestamp field to epoch seconds if it's a datetime
    or Firestore timestamp-like object.
    """
    ts = doc.get("timestamp")
    try:
        if isinstance(ts, datetime):
            doc["timestamp"] = int(ts.replace(tzinfo=timezone.utc).timestamp())
        elif isinstance(ts, dict):
            if "_seconds" in ts:
                doc["timestamp"] = int(ts["_seconds"])
            elif "seconds" in ts:
                doc["timestamp"] = int(ts["seconds"])
    except Exception:
        pass
    return doc
