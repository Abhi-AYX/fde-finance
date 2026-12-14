"""Cloud Scheduler -> Drive folder -> Alteryx Plan, with Firestore checkpoints."""
from datetime import datetime, timezone
import hashlib
import json
import os
import re
import time
import uuid
import functions_framework
from google.cloud import firestore
import requests
from auth import access_token, checked_json, drive_session, env

DRIVE = 'https://www.googleapis.com/drive/v3'
FOLDER = 'application/vnd.google-apps.folder'
MAX_BATCH = 400  # Version markers and state fit in one atomic commit.


def emit(event, **fields):
    print(json.dumps({'event': event, **fields}, default=str), flush=True)


def state_ref(db):
    return db.collection('drive_plan_polls').document(env('WATCH_ID'))


class Busy(RuntimeError):
    pass


class NeedsReview(RuntimeError):
    pass


def acquire(db, ref, owner):
    @firestore.transactional
    def claim(tx):
        state = ref.get(transaction=tx).to_dict() or {}
        if state.get('lease_until', 0) > time.time():
            raise Busy('Previous poll is active')
        binding = {k: os.environ.get(k, '') for k in (
            'DRIVE_FOLDER_ID', 'DRIVE_ID', 'DRIVE_SERVICE_ACCOUNT', 'PLAN_ID', 'ALTERYX_API_BASE')}
        if state.get('binding') and state['binding'] != binding:
            raise NeedsReview('Configuration changed; use a new WATCH_ID')
        tx.set(ref, {'lease_owner': owner, 'lease_until': time.time() + 600,
                     'binding': binding}, merge=True)
        return state
    return claim(db.transaction())


def owned_update(db, ref, owner, update):
    @firestore.transactional
    def save(tx):
        state = ref.get(transaction=tx).to_dict() or {}
        if state.get('lease_owner') != owner or state.get('lease_until', 0) <= time.time():
            raise Busy('Poll lease expired')
        tx.update(ref, update)
    save(db.transaction())


def release(db, ref, owner):
    @firestore.transactional
    def unlock(tx):
        if (ref.get(transaction=tx).to_dict() or {}).get('lease_owner') == owner:
            tx.update(ref, {'lease_until': 0, 'lease_owner': ''})
    unlock(db.transaction())


def list_files(session):
    folder_id = env('DRIVE_FOLDER_ID')
    if not re.fullmatch(r'[A-Za-z0-9_-]+', folder_id):
        raise ValueError('Invalid DRIVE_FOLDER_ID')
    folder = checked_json(session.get(f'{DRIVE}/files/{folder_id}',
        params={'supportsAllDrives': 'true', 'fields': 'mimeType,trashed,driveId'},
        timeout=20), 'Drive folder')
    if folder.get('mimeType') != FOLDER or folder.get('trashed'):
        raise ValueError('Folder is inaccessible, trashed, or not a folder')
    drive_id = os.environ.get('DRIVE_ID', '')
    if drive_id and folder.get('driveId') != drive_id:
        raise ValueError('Folder does not belong to DRIVE_ID')
    params = {'q': f"'{folder_id}' in parents and trashed = false and mimeType != '{FOLDER}'",
              'spaces': 'drive', 'pageSize': 1000,
              'supportsAllDrives': 'true', 'includeItemsFromAllDrives': 'true',
              'fields': 'nextPageToken,incompleteSearch,files(id,version,modifiedTime)'}
    if drive_id:
        params.update(corpora='drive', driveId=drive_id)
    else:
        params['corpora'] = 'user'
    files = {}
    while True:
        page = checked_json(session.get(f'{DRIVE}/files', params=params, timeout=30), 'Drive list')
        if page.get('incompleteSearch'):
            raise RuntimeError('Drive returned an incomplete search; checkpoint unchanged')
        for file in page.get('files', []):
            if not file.get('id') or not str(file.get('version', '')).isdigit():
                raise RuntimeError('Drive returned missing file ID/version')
            old = files.get(file['id'])
            if not old or int(file['version']) > int(old['version']):
                files[file['id']] = file
        if not page.get('nextPageToken'):
            return list(files.values())
        params['pageToken'] = page['nextPageToken']


def marker_id(file_id):
    return hashlib.sha256(file_id.encode()).hexdigest()


def unseen(files, processed):
    # Version is monotonic. Timestamp ties and stale listings are safe.
    return sorted((f for f in files if int(f['version']) >
                   int(processed.get(marker_id(f['id']), {}).get('version', -1))),
                  key=lambda f: f['id'])


def checkpoint(db, ref, owner, pending, run_id):
    @firestore.transactional
    def commit(tx):
        current = ref.get(transaction=tx).to_dict() or {}
        if current.get('lease_owner') != owner or current.get('lease_until', 0) <= time.time():
            raise Busy('Poll lease expired')
        for file in pending['files']:
            tx.set(ref.collection('files').document(marker_id(file['id'])),
                   {**file, 'run_id': str(run_id)})
        update = {'pending_run': firestore.DELETE_FIELD, 'last_run_id': str(run_id),
                  'last_error': firestore.DELETE_FIELD}
        if pending['complete']:
            # Save scan START, never the later completion time.
            update['last_checked_at'] = pending['scan_started_at']
        tx.update(ref, update)
    commit(db.transaction())


def submit_plan(token):
    base = env('ALTERYX_API_BASE').rstrip('/')
    if base not in {f'https://api.{r}.alteryxcloud.com' for r in ('us1', 'eu1', 'au1')}:
        raise ValueError('Unsupported Alteryx API region')
    plan_id = env('PLAN_ID')
    if not plan_id.isdigit():
        raise ValueError('PLAN_ID must be numeric')
    response = requests.post(f'{base}/plans/v1/plans/{plan_id}/run',
        headers={'Authorization': f'Bearer {token}', 'User-Agent': 'drive-plan-poll/2.0',
                 'Accept': 'application/json'}, timeout=(5, 30), allow_redirects=False)
    result = checked_json(response, 'Plan submission')
    if not result.get('planSnapshotRunId'):
        raise NeedsReview('Plan did not return planSnapshotRunId; inspect validation')
    return str(result['planSnapshotRunId'])


def poll(db, ref, owner, state):
    pending = state.get('pending_run')
    if pending:
        if not pending.get('run_id'):
            raise NeedsReview('Unknown Plan submission outcome; see README recovery')
        checkpoint(db, ref, owner, pending, pending['run_id'])
        return {'status': 'checkpoint_recovered', 'run_id': pending['run_id']}
    started = datetime.now(timezone.utc)
    with drive_session() as session:
        files = list_files(session)
    processed = {s.id: s.to_dict() for s in ref.collection('files').stream(timeout=60)}
    candidates = unseen(files, processed)
    if not candidates:
        owned_update(db, ref, owner, {'last_checked_at': started, 'last_error': firestore.DELETE_FIELD})
        return {'status': 'no_changes', 'files_checked': len(files)}
    token = access_token(ref)
    pending = {'files': candidates[:MAX_BATCH], 'scan_started_at': started,
               'complete': len(candidates) <= MAX_BATCH}
    # Persist intent before POST; never blindly replay an ambiguous external call.
    owned_update(db, ref, owner, {'pending_run': pending})
    run_id = submit_plan(token)
    pending['run_id'] = run_id
    owned_update(db, ref, owner, {'pending_run': pending})
    checkpoint(db, ref, owner, pending, run_id)
    return {'status': 'plan_submitted', 'run_id': run_id,
            'files_detected': len(pending['files']), 'deferred': max(0, len(candidates) - MAX_BATCH)}


@functions_framework.http
def check_drive(request):
    # Cloud Run IAM validates Scheduler's OIDC token before this entry point.
    if request.method != 'POST':
        return ({'error': 'Use POST'}, 405)
    db = firestore.Client(project=env('GCP_PROJECT'))
    ref, owner = state_ref(db), str(uuid.uuid4())
    try:
        state = acquire(db, ref, owner)
    except Busy:
        return ({'status': 'busy'}, 409)
    except NeedsReview as exc:
        emit('needs_review', reason=str(exc))
        return ({'status': 'needs_review'}, 503)
    try:
        result = poll(db, ref, owner, state)
        emit('poll_complete', **result)
        return (result, 200)
    except Exception as exc:
        reason = str(exc) if isinstance(exc, (RuntimeError, ValueError)) else type(exc).__name__
        emit('poll_failed', reason=reason)
        owned_update(db, ref, owner, {'last_error': reason})
        return ({'status': 'failed', 'message': 'Inspect Firestore last_error'}, 503)
    finally:
        release(db, ref, owner)
