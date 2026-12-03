"""Send one OnChain Watch transition through the existing Cloudflare sender."""

import json
import re
from dataclasses import dataclass
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

SENDER = "access@verify.market-insight-global.com"
EVENT_LABELS = {"depeg_opened": "depeg threshold crossed", "depeg_recovered": "peg recovered"}
COINS = frozenset({"USDT", "USDC", "DAI", "FRAX", "USDE", "FDUSD", "PYUSD"})
RECIPIENT = re.compile(r"[a-z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-z0-9.-]+\.[a-z0-9-]+")
RESULT_FIELDS = {
    "delivered": "delivered",
    "queued": "queued",
    "permanent_bounces": "bounced",
    "suppressed_recipients": "suppressed",
}
MAX_RESPONSE = 8192


@dataclass(frozen=True)
class DeliveryReceipt:
    status: str
    message_id: str | None = None


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def valid_recipient(recipient):
    return isinstance(recipient, str) and len(recipient) <= 254 and RECIPIENT.fullmatch(recipient) is not None


def _read_json(response):
    raw = response.read(MAX_RESPONSE + 1)
    return json.loads(raw) if len(raw) <= MAX_RESPONSE else None


def _accepted(payload, recipient):
    if not isinstance(payload, dict) or payload.get("success") is not True or payload.get("errors", []) != []:
        return DeliveryReceipt("delivery_unknown")
    result = payload.get("result")
    if not isinstance(result, dict):
        return DeliveryReceipt("delivery_unknown")

    message_id = result.get("message_id")
    if not isinstance(message_id, str) or not re.fullmatch(r"[\x21-\x7e]{1,512}", message_id):
        return DeliveryReceipt("delivery_unknown")

    matched = []
    for field, status in RESULT_FIELDS.items():
        addresses = result.get(field, [])
        if addresses == [recipient]:
            matched.append(status)
        elif addresses != []:
            return DeliveryReceipt("delivery_unknown", message_id)
    status = matched[0] if len(matched) == 1 else "delivery_unknown"
    return DeliveryReceipt(status, message_id)


def _rejected(error):
    if error.code not in {400, 401, 403, 404, 409}:
        return DeliveryReceipt("delivery_unknown")
    payload = _read_json(error)
    if not isinstance(payload, dict) or payload.get("success") is not False or payload.get("result") is not None:
        return DeliveryReceipt("delivery_unknown")
    errors = payload.get("errors")
    if not isinstance(errors, list) or not errors or any(not isinstance(item, dict) for item in errors):
        return DeliveryReceipt("delivery_unknown")
    if error.code == 409:
        if (len(errors) == 1 and errors[0].get("code") == 10206
                and errors[0].get("message") == "email.sending.error.email.sending_not_ready"):
            return DeliveryReceipt("retryable")
        return DeliveryReceipt("delivery_unknown")
    if error.code == 400 and [item.get("code") for item in errors] == [10205]:
        return DeliveryReceipt("suppressed")
    return DeliveryReceipt("rejected")


def create_sender(account_id, token):
    """The caller supplies the protected credential and an already verified destination."""
    if not re.fullmatch(r"[0-9a-f]{32}", account_id) or not re.fullmatch(r"[A-Za-z0-9_-]+", token):
        raise ValueError("Invalid Cloudflare Email Sending configuration")
    url = f"https://api.cloudflare.com/client/v4/accounts/{account_id}/email/sending/send"
    opener = build_opener(ProxyHandler({}), _NoRedirect())

    def send(recipient, event_type, symbol, *, synthetic=False):
        if not valid_recipient(recipient) or event_type not in EVENT_LABELS or symbol not in COINS:
            return DeliveryReceipt("rejected")
        transition = f"{symbol}: {EVENT_LABELS[event_type]}"
        payload = {
            "from": SENDER,
            "to": recipient,
            "subject": f"OnChain Watch — {transition}",
            "text": f"Your OnChain Watch recorded this transition: {transition}.\n"
                    "Review the event or disable email for this watch in OnChain Watch.",
        }
        if synthetic:
            payload["subject"] = f"[TEST] {payload['subject']}"
            payload["text"] = f"Synthetic OnChain Watch delivery test for {symbol}. No market event is asserted."
        request = Request(url, json.dumps(payload).encode(), {
            "Authorization": f"Bearer {token}", "Content-Type": "application/json",
        }, method="POST")
        try:
            try:
                with opener.open(request, timeout=8) as response:
                    return _accepted(_read_json(response), recipient)
            except HTTPError as error:
                with error:
                    return _rejected(error)
        except (OSError, ValueError, RecursionError, HTTPException):
            return DeliveryReceipt("delivery_unknown")

    return send
