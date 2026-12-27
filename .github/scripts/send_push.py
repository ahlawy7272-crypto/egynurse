#!/usr/bin/env python3
"""Send Egynurse update push: read tokens from Firestore, subscribe to
topic, send one topic message. Secret: FIREBASE_SERVICE_ACCOUNT_JSON
(GitHub Actions secret only; never commit it)."""
import json, os, sys
import firebase_admin
from firebase_admin import credentials, firestore, messaging

TOPIC = "egynurse-updates"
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
tokens = [d.to_dict().get("token") for d in docs]
tokens = [t for t in tokens if t]
print(f"registered tokens: {len(tokens)}")
if not tokens:
    print("::error::no registered tokens yet"); sys.exit(1)
for i in range(0, len(tokens), 1000):
    resp = messaging.subscribe_to_topic(tokens[i:i+1000], TOPIC)
    print(f"subscribe success={resp.success_count} failure={resp.failure_count}")
    for err in resp.errors:
        print("subscribe error:", err.index, err.reason)
msg = messaging.Message(
    notification=messaging.Notification(title=title, body=body),
    data={"url": url},
    topic=TOPIC,
    webpush=messaging.WebpushConfig(
        notification=messaging.WebpushNotification(icon="https://ahlawy7272-crypto.github.io/egynurse/assets/icon-192.png", dir="rtl", lang="ar"),
        fcm_options=messaging.WebpushFCMOptions(link=url),
    ),
)
print("sent:", messaging.send(msg))
