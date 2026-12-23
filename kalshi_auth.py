"""
Kalshi signs every request - including the WebSocket handshake - with
RSA-PSS over a string built from the timestamp, HTTP method, and path.
This mirrors Kalshi's own documented signing scheme exactly.
"""

import base64
import time

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding


def load_private_key(path: str):
    with open(path, "rb") as f:
        return serialization.load_pem_private_key(f.read(), password=None)


def _sign_pss_text(private_key, text: str) -> str:
    signature = private_key.sign(
        text.encode("utf-8"),
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.DIGEST_LENGTH,
        ),
        hashes.SHA256(),
    )
    return base64.b64encode(signature).decode("utf-8")


def build_ws_headers(key_id: str, private_key) -> dict:
    """Headers required to open the Kalshi WebSocket connection."""
    timestamp = str(int(time.time() * 1000))
    method = "GET"
    path = "/trade-api/ws/v2"
    msg_string = timestamp + method + path
    signature = _sign_pss_text(private_key, msg_string)

    return {
        "KALSHI-ACCESS-KEY": key_id,
        "KALSHI-ACCESS-SIGNATURE": signature,
        "KALSHI-ACCESS-TIMESTAMP": timestamp,
    }
