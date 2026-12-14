"""Drive identity and Alteryx OAuth refresh, based on the uploaded example."""
import base64
import json
import os
from urllib.parse import urlsplit
import google.auth
from google.auth import impersonated_credentials
from google.auth.transport.requests import AuthorizedSession
from google.cloud import firestore, secretmanager
import requests

def env(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Missing configuration: {name}")
    return value

def drive_session():
    source, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    creds = impersonated_credentials.Credentials(
        source_credentials=source,
        target_principal=env("DRIVE_SERVICE_ACCOUNT"),
        target_scopes=["https://www.googleapis.com/auth/drive.metadata.readonly"],
        lifetime=3600,
    )
    return AuthorizedSession(creds)

def checked_json(response, operation):
    if not 200 <= response.status_code < 300:
        raise RuntimeError(f"{operation}: HTTP {response.status_code}")
    return response.json()

def jwt_claims(token):
    # Decode only the admin-provisioned secret; this is not JWT authentication.
    payload = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))

def token_endpoint(issuer):
    url = urlsplit(issuer)
    if (url.scheme != "https" or not url.hostname
            or not url.hostname.endswith(".alteryxcloud.com")
            or url.username or url.password or url.port not in (None, 443)
            or url.query or url.fragment):
        raise ValueError("Untrusted Alteryx issuer; review issuer before extending allowlist")
    return issuer.rstrip("/") + "/token"

def access_token(ref):
    sm = secretmanager.SecretManagerServiceClient()
    parent = env("ALTERYX_SECRET")
    current = sm.access_secret_version(request={"name": parent + "/versions/latest"}, timeout=10)
    creds = json.loads(current.payload.data.decode())
    # A refresh may have succeeded remotely but failed before local persistence.
    # Never automatically reuse a possibly consumed refresh token.
    state = ref.get(timeout=10).to_dict() or {}
    intent = state.get("refresh_intent")
    if intent == current.name:
        raise RuntimeError("Refresh outcome unknown: replace token pair; see recovery guide")
    if intent:
        ref.update({"refresh_intent": firestore.DELETE_FIELD})
    claims = jwt_claims(creds["access_token"])
    endpoint = token_endpoint(claims["iss"])
    ref.update({"refresh_intent": current.name})
    # Match uploaded sample: refresh_token grant, client_id from JWT; no client_secret.
    response = requests.post(endpoint, data={"grant_type": "refresh_token",
        "refresh_token": creds["refresh_token"], "client_id": claims["client_id"]},
        timeout=(5, 20), allow_redirects=False)
    fresh = checked_json(response, "Alteryx token refresh")
    if not fresh.get("access_token") or not fresh.get("refresh_token"):
        raise RuntimeError("Refresh response missing rotated token pair")
    sm.add_secret_version(request={"parent": parent,
        "payload": {"data": json.dumps(fresh).encode()}}, timeout=10)
    ref.update({"refresh_intent": firestore.DELETE_FIELD})
    return fresh["access_token"]
