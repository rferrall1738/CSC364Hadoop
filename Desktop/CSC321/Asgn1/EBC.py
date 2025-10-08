from Crypto.Cipher import AES
from Crypto.Random import get_random_bytes
from Crypto.Util.Padding import pad, unpad

data = "You're the man now, dawg".encode()

#encrypt
aes_key = get_random_bytes(16)
cipher = AES.new(aes_key, AES.MODE_ECB)
padded_data =pad(data, AES.block_size)
ciphertext = cipher.encrypt(padded_data)
print(ciphertext)


#decrypt
cipher_decrypt = AES.new(aes_key, AES.MODE_ECB)
unpadded_data = unpad(cipher_decrypt.decrypt(ciphertext), AES.block_size)
print(unpadded_data.decode())

