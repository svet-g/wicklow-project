"""
README
------
Please run this script to generate output, it is safe.

This script asks for a date of birth in DDMM format and uses it as the
key to decrypt a hard-coded, encrypted message. Only the correct DOB
will decrypt it; the plaintext is not stored anywhere in this file.
"""

import hashlib
import hmac
import base64

# Encrypted message (base64). Layout after decoding: salt[16] + hmac_tag[32] + ciphertext.
ENCRYPTED = (
    "geRHVe6EtSrOqUawasmkuDTOD2EymgDtx3GuN180XKQovP0P1r6qcczK29tuhmAhIr4D"
    "JZZDbyVEN3LPZfiL1IYL6sfqDdl8Cui3oyWB011LVnusDaTEbTStZHSrlCNV63Rmaa1"
    "iXhDRQCkmBi3hqfI4RSAKdeugXYZLy3wpvjerFg1gwCVkMqjkgsyIhZssjjFH4J2+ES"
    "JRc9rHRTqWpmCP1fL1klOOKQqfXx/L3jQDCljTu7Th3zHahk/bXrMDqQv8tjmFfXmm8"
    "RAqcl/3PiZs2awUEn6WIDtKD38iMX7EFvdN1rDMrxoTT4MP7hvMycvHNq6FACYrtTiu"
    "nR/grNC1NtG2Ld+szqYz7Yqe33zDwui5x14uQGcNMgRrAQpCoXSD42Xg"
)

ITERATIONS = 200_000  # PBKDF2 work factor


def derive(passphrase: str, salt: bytes, length: int) -> bytes:
    """Derive `length` bytes of key material from the passphrase and salt."""
    return hashlib.pbkdf2_hmac("sha256", passphrase.encode(), salt, ITERATIONS, dklen=length)


def decrypt(blob_b64: str, passphrase: str):
    """Return the decrypted text, or None if the passphrase is wrong."""
    blob = base64.b64decode(blob_b64)
    salt, tag, ct = blob[:16], blob[16:48], blob[48:]
    keymat = derive(passphrase, salt, len(ct) + 32)
    keystream, mac_key = keymat[: len(ct)], keymat[len(ct):]
    # Verify integrity before trusting the result — a wrong key fails here.
    if not hmac.compare_digest(hmac.new(mac_key, ct, hashlib.sha256).digest(), tag):
        return None
    return bytes(a ^ b for a, b in zip(ct, keystream)).decode("utf-8")


if __name__ == "__main__":
    entry = input("Enter date of birth (DDMM): ").strip()
    message = decrypt(ENCRYPTED, entry)
    if message is None:
        print("Incorrect date of birth. Unable to decode.")
    else:
        print()
        print(message)