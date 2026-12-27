#!/usr/bin/env python3
"""Send Egynurse update push: read tokens from Firestore, try topic
subscribe + one topic message; if topic management is PERMISSION_DENIED
(service account without topic-management permission), fall back to sending
directly to the registered tokens via multicast.
Secret: FIREBASE_SERVICE_ACCOUNT_JSON (GitHub Actions secret only;
never commit it)."""
import json, os, sys
import firebase_admin
from firebase_admin import credentials, firestore, messaging

TOPIC = "egynurse-updates"
ICON = "https://ahlawy7272-crypto.github.io/egynurse/assets/icon-192.png"
title = os.environ.get("PUSH_TITLE") or "Egynurse — تحديث جديد"
body = os.environ.get("PUSH_BODY") or "فيه جديد على الموقع، افتحه عشان تشوفه 💊"
url = os.environ.get("PUSH_URL") or "https://ahlawy7272-crypto.github.io/egynurse/?view=tips"

raw = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON", "")
if not raw:
    print("::error::FIREBASE_SERVICE_ACCOUNT_JSON secret is missing"); sys.exit(1)
cred = credentials.Certificate(json.loads(raw))
firebase_admin.initialize_app(cred)
db = firestore.client()
docs = list(db.collection("pushTokens").stream())
# token -> Firestore doc id, so dead tokens can be pruned after sending
token_docs = {}
for d in docs:
    tok = (d.to_dict() or {}).get("token")
    if tok:
        token_docs[tok] = d.id
tokens = list(token_docs)
print(f"registered tokens: {len(tokens)}")
if not tokens:
    print("::error::no registered tokens yet"); sys.exit(1)


def webpush():
    # NOTE: no dir= kwarg — the installed firebase-admin rejects it.
    return messaging.WebpushConfig(
        notification=messaging.WebpushNotification(icon=ICON),
        fcm_options=messaging.WebpushFCMOptions(link=url),
    )


def is_permission_denied(exc):
    text = f"{type(exc).__name__} {getattr(exc, 'code', '')} {exc}".lower()
    return "permission" in text and "denied" in text


def send_topic():
    for i in range(0, len(tokens), 1000):
        resp = messaging.subscribe_to_topic(tokens[i:i + 1000], TOPIC)
        print(f"subscribe success={resp.success_count} failure={resp.failure_count}")
        for err in resp.errors:
            print("subscribe error:", err.index, err.reason)
            if "permission" in str(err.reason).lower():
                raise PermissionError(f"subscribe_to_topic: {err.reason}")
    msg = messaging.Message(
        notification=messaging.Notification(title=title, body=body),
        data={"url": url},
        topic=TOPIC,
        webpush=webpush(),
    )
    print("sent (topic):", messaging.send(msg))


def send_direct():
    """Multicast straight to tokens (max 500 per message); prune dead ones."""
    send_fn = getattr(messaging, "send_each_for_multicast", None) \
        or messaging.send_multicast
    total_ok = total_fail = 0
    for i in range(0, len(tokens), 500):
        chunk = tokens[i:i + 500]
        msg = messaging.MulticastMessage(
            notification=messaging.Notification(title=title, body=body),
            data={"url": url},
            tokens=chunk,
            webpush=webpush(),
        )
        resp = send_fn(msg)
        total_ok += resp.success_count
        total_fail += resp.failure_count
        print(f"multicast chunk {i // 500}: success={resp.success_count} "
              f"failure={resp.failure_count}")
        for tok, r in zip(chunk, resp.responses):
            if r.success:
                continue
            code = getattr(r.exception, "code", "") or str(r.exception)
            print("send error:", code)
            if "registration-token-not-registered" in str(code) \
                    or "invalid-registration-token" in str(code):
                try:
                    db.collection("pushTokens").document(token_docs[tok]).delete()
                    print("pruned dead token doc:", token_docs[tok])
                except Exception as e:  # pruning must never fail the send
                    print("prune failed (ignored):", e)
    print(f"sent (direct multicast): success={total_ok} failure={total_fail}")
    if total_ok == 0:
        print("::error::push failed for every registered token"); sys.exit(1)


try:
    send_topic()
except Exception as e:
    if is_permission_denied(e) or isinstance(e, PermissionError):
        print(f"topic path PERMISSION_DENIED ({e}); "
              "falling back to direct token multicast")
        send_direct()
    else:
        raise
