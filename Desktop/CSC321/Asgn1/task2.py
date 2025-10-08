import task1
from Crypto.Random import get_random_bytes

BLOCK = 16
PRE = b'userid=456;userdata='
POST = b';session-id=31337'

KEY = get_random_bytes(BLOCK)
IV = get_random_bytes(BLOCK)

#function that url encodes ; and = with the cbc encrypter from task1
def submit(data: str) -> bytes:
    url_encode = data.replace(';', '%3B').replace('=', '%3D')
    msg = PRE + url_encode.encode() + POST
    ciphertext = task1.cbc_encrypter(msg, KEY, IV)
    return IV + ciphertext

#function that verifies if ';admin=true;' exists in the string
def verify(cipher: bytes, debug: bool = False) -> bool:
    iv = cipher[:BLOCK]
    ct = cipher[BLOCK:]
    try:
        plaintext = task1.decrypt_cbc_builtin(ct, KEY, iv)
        if debug:
            print(f"Decrypted plaintext: {plaintext }")
            print(f"Verify: {b';admin=true;' in plaintext }")
        return b";admin=true;" in plaintext
    except Exception as e:
        if debug:
            print(f"Decryption failed: {e}")
        return False


def bitflipper(cipher: bytes, target_index: int, og_block: bytes, target_block: bytes) -> bytes:
    if len(og_block) != len(target_block):
        raise ValueError("blocks must be the same length")

    ciphertext = bytearray(cipher[BLOCK:])

    # Calculate XOR mask between og and target blocks
    mask = bytes(task1.xord(og_block, target_block))

    #index of the previous ciphertext block
    prev = target_index - 1
    start = prev * BLOCK
    for i, m in enumerate(mask):
        ciphertext[start + i] ^= m

    return  bytes(ciphertext)


def main():
    msg = "You're the man now, dawg"
    target = b";admin=true;"

    print("Pre Flip:")
    #check to see submit worked
    print("submit:",submit(msg))
    verify(submit(msg),debug=True)


    word_bytes = msg.encode('utf-8')
    pad_len = (BLOCK - ((len(PRE) + len(word_bytes)) % BLOCK)) % BLOCK
    padded = "A" * pad_len

    attack = b':admin>true:'
    submit_msg = msg + padded + attack.decode()

    cipher = submit(submit_msg)

    #find the block position and the index
    block_pos = len(PRE) + len(word_bytes) + pad_len
    index = block_pos // BLOCK

    tampered = bitflipper(cipher, index, attack, target)

    print("Post flip:")
    #check to see if it worked
    verify(tampered, debug=True)

if __name__ == "__main__":
    main()