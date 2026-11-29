import json

from cryptography.fernet import Fernet


class FernetCipher:
    def __init__(self, key: str):
        self._cipher = Fernet(key.encode("ascii"))

    def encrypt(self, data: dict) -> bytes:
        return self._cipher.encrypt(json.dumps(data).encode())

    def decrypt(self, data: bytes) -> dict:
        return json.loads(self._cipher.decrypt(data))
