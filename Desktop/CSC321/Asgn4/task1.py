import os,time
from typing import Dict, Optional, List
from Crypto.Hash import SHA256
import math
import pandas as pd
import matplotlib.pyplot as plt


#computs the hash of raw bytes and returns the digest as bytes
def hash_bytes(b: bytes) -> bytes:
    return SHA256.new(b).digest()

#computes the number of bytes that are different between 2 hashes
def bytes_difference(b1: bytes, b2: bytes) -> int:
    return sum(1 for a, b in zip(b1, b2) if a != b)

#computes the hash of string and returns the digest as hex string
def hash_hex(s) -> str:
    if isinstance(s, str):
        s = s.encode('utf-8')
    hashed = SHA256.new(s)
    return hashed.hexdigest()

#computes the hamming distance between 2 bytes returns the distance as an int
def hamming_distance(b1: bytes, b2: bytes)-> int:
   return sum((a ^ b).bit_count() for a, b in zip(b1, b2))


#boolean check to see if the two hashes are one bit hamming distance
def one_bit_diff(hash1: bytes, hash2: bytes) -> bool:
    return hamming_distance(hash1, hash2) == 1

#truncates the total hash to an n limited amount
def truncate_bits(digest: bytes, n:int) -> int:
    if not (8 <= n <= 50):
        raise ValueError('n must be between 8 and 50')

    total = int.from_bytes(digest, 'big')
    return total >> (256 - n)

#truncates the hash to n bits and returns as hex string
def truncate_hex(digest: bytes, n:int) -> str:
    d = truncate_bits(digest, n)
    hex_len = (n + 3) //4
    return f"{d:0{hex_len}x}"


#just flips the bit at the end to make the bytes one bit away
def make_one_bit_diff(b: bytes) -> bytes:
    new_b = bytearray(b)
    new_b[0] ^= 0b00000001
    return bytes(new_b)

#finds the birthday collision for the first n bits of the hash
def birthday(n: int, m_len: int) -> tuple[Optional[tuple[bytes,bytes]], int, float]:
    #don't want it to crash but runs long enough
    max_attempts = 4*trials(n)
    seen: Dict[int,bytes]  ={}  
    attempts = 0
    start = time.time()
    #loop until cap is hit
    while attempts < max_attempts:
        m = os.urandom(m_len)
        d = truncate_bits(hash_bytes(m), n)
        attempts += 1
        if d in seen and seen[d] != m:
            #measured in ms
            total_time = (time.time() - start) * 1000
            return (seen[d], m), attempts, total_time
        
        seen[d] = m
    total_time = (time.time() - start) * 1000
    return None, attempts, total_time

#expected number of trials to find a collision with probability p based
# on the approximation from the birthday function
def trials(n: int, p :float = 0.5)-> int:
    N = 1 << n
    return math.ceil(math.sqrt(2 * N * math.log(1 / (1 - p))))

#1a
def one_a():
    a = "howdy"
    b = "howdz"
    print("a:" , hash_hex(a))
    print("b:" , hash_hex(b))


#1b
def one_b():
    runs = [b"howdy", b"waffle",b"lebron", b"very secure secret"]  # repeat a few times
    for i, m in enumerate(runs, 1):
        m1 = make_one_bit_diff(m)
        one = hamming_distance(m, m1)


        h = hash_bytes(m)
        h1 = hash_bytes(m1)

        print(f"\nRun {i}")
        print("m  hash:", h.hex())
        print("m1 hash:", h1.hex())
        print("input bit distance:", one)  # must be 1
        print("hamming distance:", hamming_distance(h, h1))  # ~128 on average
        print("digest bytes different:", bytes_difference(h, h1))

#1c
#runs the birthday function from 8 - 50 with increments of 2 and plots the results with pandas df to plot resultws
def try_birthday() -> pd.DataFrame:
    rows: List[dict] =[]
    for n in range(8, 52, 2):  # 8 - 50 increments of 2
        print("at size: ", n)
        pair, attempts, total_time = birthday(n, m_len=8)

        if pair:
            m0, m1 = pair
            h0 = truncate_bits(hash_bytes(m0), n)
            h1 = truncate_bits(hash_bytes(m1), n)
            print("Found birthday collision:")
            print("m0 =", m0)
            print("m1 =", m1)
            print("Truncated digests:", h0, h1)
            print(f"Time: {total_time:.3f}ms")
            print("Expected trials:", trials(n))
        else:
            print("No collision found within sample limit.")
        
        rows.append({
            'bits': n,
            'time_ms': total_time,
            'expected_trials': trials(n),
            'found': pair is not None,
            'inputs': attempts
        })
    df = pd.DataFrame(rows)
    df.to_csv('birthdayresults.csv', index=False)
    return df

def plotter(df: pd.DataFrame):
    # Plot 1: digest size -time (ms)
    df.plot(x="bits", y="time_ms",
                  title="Digest Size vs Collision Time",
                  xlabel="Hash Size",
                  ylabel="Time (ms)")

    plt.show()

    # Plot 2: digest size -number of inputs 
    df.plot(x="bits", y="inputs",
                  title="Digest Size vs Number of Inputs",
                  xlabel="Hash Size",
                  ylabel="Inputs")
    plt.show()


if __name__ == '__main__':
    #try_birthday()
    #plotter(pd.read_csv('birthdayresults.csv'))
    one_a()
    one_b()

