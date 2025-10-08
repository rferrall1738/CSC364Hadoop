from __future__ import annotations
from pathlib import Path
from Crypto.Cipher import AES
from Crypto.Util.Padding import unpad
from Crypto.Random import get_random_bytes
import argparse

#block size
BLOCK = 16

#uses
#python task1.py -m ecb -i mustang.bmp -o mustang.ecb.bmp
#python task1.py -m ecb -i cp-logo.bmp -o cp-logo.ecb.bmp
#python task1.py -m cbc -i mustang.bmp -o mustang.cbc.bmp
#python task1.py -m cbc -i cp-logo.bmp -o cp-logo.cbc.bmp

#pads data with PKCS#7
def padder(data: bytes, block_size: int = BLOCK) -> bytes:
    if block_size <= 0 or block_size > 127:
        raise ValueError("Invalid block size")
    padding_length = block_size - (len(data) % block_size)
    return data + bytes([padding_length]) * padding_length

#xor two bytes objects
def xord(a: bytes, b:bytes) -> bytes:
    return bytes(x ^ y for x, y in zip(a, b))

def chunk_it(data: bytes, size: int = BLOCK):
    for i in range(0, len(data), size):
        yield data[i:i+size]

#encrypts a block of 16 bytes using AES ECB primitive
def aes_encrypt(key: bytes, block: bytes) -> bytes:
    if len(block) != BLOCK:
        raise ValueError("block must be 16 bytes long")
    cipher = AES.new(key, AES.MODE_ECB)
    return cipher.encrypt(block)

#homemade ecb encrypter
def ecb_encrypter(pt: bytes, key: bytes) -> bytes:
    padded = padder(pt, BLOCK)
    cipher = bytearray()

    for block in chunk_it(padded, BLOCK):
        cipher += aes_encrypt(key, block)
    return bytes(cipher)

#homemade cbc encrypter
def cbc_encrypter(pt: bytes, key: bytes, iv: bytes) -> bytes:
    if len(iv) != BLOCK:
        raise ValueError("iv must be 16 bytes long")
    padded = padder(pt, BLOCK)
    ciphertext = bytearray()
    prev = iv
    for block in chunk_it(padded, BLOCK):
        x = xord(block, prev)
        cipher = aes_encrypt(key, x)
        ciphertext += cipher
        prev = cipher
    return bytes(ciphertext)


#returns the length of the bmp header
def bmp_header( _ : bytes) -> int:
    return 54

#debug with the use of built-in decrypters
def decrypt_ecb_builtin(ciphertext: bytes, key: bytes) -> bytes:
    cipher = AES.new(key, AES.MODE_ECB)
    return unpad(cipher.decrypt(ciphertext), BLOCK)

#debug with the use of built-in decrypters
def decrypt_cbc_builtin(ciphertext: bytes, key: bytes, iv: bytes) -> bytes:
    cipher = AES.new(key, AES.MODE_CBC, iv=iv)
    return unpad(cipher.decrypt(ciphertext), BLOCK)


def main():
    #all of the flags acceptable
    parser = argparse.ArgumentParser(description="Encrypt/Decrypt BMP files using ECB or CBC mode")
    parser.add_argument("-m", "--mode", choices=["ecb", "cbc"], required=True, help="Encryption mode")
    parser.add_argument("-i", "--input", required=True, help="Input file")
    parser.add_argument("-o", "--output", required=True, help="Output file")
    parser.add_argument("-iv", "--iv", help="Initialization vector for CBC mode")
    parser.add_argument("-d", action="store_true", help="Debug decrypters")


    args = parser.parse_args()
    data = Path(args.input).read_bytes()
    header_len = bmp_header(data)
    header, plaintext = data[:header_len], data[header_len:]

    key = get_random_bytes(BLOCK)

    #call ecb encryption algorithm
    if args.mode == "ecb":
        cipher = ecb_encrypter(plaintext, key)
        Path(args.output).write_bytes(header + cipher)

        #debug to see if it returns to og plaintext
        if args.d:
            decrypted = decrypt_ecb_builtin(cipher, key)
            Path(args.output + ".dec.bmp").write_bytes(header + decrypted)

    #call cbc encryption algorithm
    elif args.mode == "cbc":
        iv = get_random_bytes(BLOCK)
        cipher = cbc_encrypter(plaintext, key, iv)
        Path(args.output).write_bytes(header +iv + cipher)

        #debug to see if it returns to og plaintext
        if args.d:
            decrypted = decrypt_cbc_builtin(cipher, key, iv)
            Path(args.output + ".dec.bmp").write_bytes(header + decrypted)
    else:
        raise ValueError("Invalid mode")

if __name__ == "__main__":
    main()
