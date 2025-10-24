import time
from bcrypt import *
from nltk.corpus import words
from multiprocessing import Event, Manager, Process, cpu_count
from typing import List, Optional, Tuple
import pandas as pd


# takes all of the words from the nltk corpus and returns list of all words with length requirement
def all_words(min_int: int = 6, max_int: int = 10) -> List[str]:
    return [word for word in words.words() if min_int <= len(word) <= max_int]


# splits the word list into chunks of core amount and returns a list of lists
def splitter(seq: List[str], n: int) -> List[List[str]]:
    if n <= 0:
        raise ValueError()
    a, b = divmod(len(seq), n)
    chunks = []
    start = 0
    for i in range(n):
        #remainder goes to the first b chunks
        size = a + (1 if i < b else 0)
        chunks.append(list(seq[start:start + size]))
        start += size
    return chunks


# worker logic that works on each chunk of the wordlist
#hashb is what is being compared
#chunk is the portion of the list of list each core is working on
#stop is when the password is found
#result is the dictionary to stroe the password
#worker_id is the core number
def worker(hashb: str, chunk: List[Tuple[int, str]], stop: Event, result, worker_id: int):
    for i, w in chunk:
        #if it already is found
        if stop.is_set():
            return
        try:
            #see if the word is the password
            #compare the hashes with checkpw()
            if checkpw(w.encode('utf-8'), hashb.encode('utf-8')):
                result['password'] = w
                result['worker_id'] = worker_id
                result['index'] = i
                stop.set()
                print(f"Worker {worker_id} found the password: {w}")
                return
        except Exception:
            continue


# parses the shadow file for user, hash, and rounds
def parser(line: str) -> Optional[Tuple[str, str, Optional[int]]]:
    line = line.strip()
    if ':' in line :
        user, rest = line.split(':', 1)
        rest = rest.strip()
    else:
        user = None
        rest = line.strip()
    #makes sure that it is bcrypt
    if '$2' not in rest:
        return None

    pos = rest.index('$2')
    hashb = rest[pos:]
    try:
        parts = hashb.split('$')
        if len(parts) >= 3 and parts[2].isdigit():
            rounds = int(parts[2])
        else:
            rounds = None
    except Exception:
        rounds = None
    return user, hashb, rounds


# runs the parallelized cracking function that splits the wordlist into chunks and passes each chunk to a worker process
#big list is the wordlist that is being cracked
def crack(hashb: str, biglist: List[str]) -> Tuple[Optional[str], int, float]:
    #max amount of cores available
    workers = (max(1, cpu_count())) * 2
    indexed = list(enumerate(biglist))

    #splits the work up the work is balacnced
    chunks = splitter(indexed, workers)

    #uses worker-manager to share state
    manager = Manager()
    part = manager.dict(password=None, worker_id=None, index=None)
    stop = manager.Event()

    procs: List[Process] = []
    start = time.time()

    for i in range(workers):
        attack = Process(target=worker, args=(hashb, chunks[i], stop, part, i), daemon=True)
        attack.start()
        procs.append(attack)

    for proc in procs:
        proc.join()

    total_time = (time.time() - start)

    #return the password
    if part['password'] is not None:
        attempts = int(part['index']) + 1
        return part['password'], attempts, total_time

# if it never returns password
    return None, len(biglist), total_time


def try_crack():
    dictionary = all_words()
    workers = (max(1, cpu_count())) * 2

    results = []

    with open('shadow.txt', 'r', encoding='utf-8') as file:

        for line in file:
            parsed = parser(line)
            if parsed is None:
                continue
            user, hashb, rounds = parsed
            print(f"Cracking password for user: {user} with hash: {hashb} using {workers} workers")
            while True:
                password, attempts, total_time = crack(hashb, dictionary)
                if password is not None:
                    print(f"Password found for user {user}: {password} in {total_time:.3f}secs")
                    results.append({
                        'user': user,
                        'password': password,
                        'rounds': rounds,
                        'time': total_time,
                        'found': True,
                        'inputs': attempts,
                        'worker': workers,
                    })
                    df = pd.DataFrame(results)
                    df.to_csv('crackresults.csv', index=False)
                    break
                else:
                    print("not found in the pass, retrying")


def try_ex():
    dictionary = all_words()
    ex = '$2b$08$J9FW66ZdPI2nrIMcOxFYI.zKGJsUXmWLAYWsNmIANUy5JbSjfyLFu'
    user, hashb, rounds = parser(ex)
    workers = max(1, cpu_count())

    print("cracking password for user:", user, "with hash:", hashb, "using", workers, "workers")
    password, attempts, total_time = crack(hashb, dictionary)
    print(password)
    print(attempts)
    print(total_time)


if __name__ == '__main__':
    try_crack()
    #print(len(all_words()))
