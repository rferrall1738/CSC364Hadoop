from Crypto.Cipher import AES
from Crypto.Random import get_random_bytes
from Crypto.Util.Padding import pad, unpad

data = "You're the man now, dawg".encode()

aes_key = get_random_bytes(16)
iv = get_random_bytes(16)


#encryption
cipher = AES.new(aes_key, AES.MODE_CBC, iv)
padded_data =pad(data, AES.block_size)

#implement own method of encryption
ciphertext = cipher.encrypt(padded_data)
print(ciphertext)

#decryption
cipher_decrypt = AES.new(aes_key, AES.MODE_CBC, iv)
decrypted_data = cipher_decrypt.decrypt(ciphertext)
unpadded_data = unpad(decrypted_data, AES.block_size)


print(unpadded_data.decode())