#!/usr/bin/env python3
# make_crypto_plots.py
# Parse OpenSSL `speed` outputs for AES & RSA and generate the two required plots.

import re
import math
from pathlib import Path
import matplotlib.pyplot as plt
import pandas as pd

AES_IN = Path("aes_speed.txt")
RSA_IN = Path("rsa.txt")

# -------------- AES PARSER --------------
# Expects the summary table section like:
# "The 'numbers' are in 1000s of bytes per second processed."
# type             16 bytes   64 bytes ... 16384 bytes
# aes-192-cbc    1004084.61k ...
#
# Returns:
#   sizes: list[int] buffer sizes
#   df: DataFrame with rows per cipher and cols "size", "throughput_bps"
def parse_aes_summary(text: str):
    # Grab the header with sizes
    header = re.search(r"type\s+((?:\d+\s+bytes\s+)+)", text)
    if not header:
        raise RuntimeError("Could not find AES header with buffer sizes. Make sure aes_speed.txt includes the final table.")
    sizes = [int(x) for x in re.findall(r"(\d+)\s+bytes", header.group(1))]

    # Lines for common names (case-insensitive)
    cipher_names = []
    for line in text.splitlines():
        if re.search(r"^\s*(aes[-_](?:128|192|256)[-_]cbc)\s", line, re.I) or re.search(r"^\s*(AES-128-CBC|AES-192-CBC|AES-256-CBC)\s", line):
            cipher_names.append(line)

    if not cipher_names:
        raise RuntimeError("No AES lines found (aes-128/192/256-cbc).")

    rows = []
    for line in cipher_names:
        # name then list of values with optional k/m suffixes
        m = re.match(r"^\s*([A-Za-z0-9\-_]+)\s+(.+)$", line)
        name = m.group(1)
        cols = m.group(2).split()
        vals_bps = []
        for v in cols[:len(sizes)]:
            v = v.lower().strip()
            mult = 1.0
            if v.endswith('k'):
                mult = 1000.0
                v = v[:-1]
            elif v.endswith('m'):
                mult = 1000_000.0
                v = v[:-1]
            vals_bps.append(float(v) * mult)  # AES already in 1000s of bytes/sec → now bytes/sec
        for sz, val in zip(sizes, vals_bps):
            rows.append({"cipher": name.lower(), "size": sz, "throughput_bps": val})
    df = pd.DataFrame(rows)
    return sizes, df

# -------------- RSA PARSER --------------
# We’ll use the final summary table format, e.g.:
# rsa  2048 bits ... sign/s  3106.9 verify/s 122369.1 encr./s 117522.7 decr./s 3044.5
#
# Returns DataFrame with columns:
#   rsa_bits, sign_ops_s, verify_ops_s, encrypt_ops_s, decrypt_ops_s, *_bytes_s
def parse_rsa_summary(text: str):
    # Try to match summary lines that contain ops/s columns
    # Two common formats:
    # 1) columns line + row lines
    table_line_re = re.compile(
        r"rsa\s+(\d+)\s+bits.*?\s([0-9.]+)\s+([0-9.]+)\s+([0-9.]+)\s+([0-9.]+)",
        re.I
    )
    rows = []
    for line in text.splitlines():
        # Look for lines like:
        # rsa  2048 bits ...  3106.9 122369.1 117522.7 3044.5
        if "rsa" in line.lower() and "bits" in line.lower():
            m = table_line_re.search(line)
            if m:
                bits = int(m.group(1))
                sign_s   = float(m.group(2))
                verify_s = float(m.group(3))
                encrypt_s= float(m.group(4))
                decrypt_s= float(m.group(5))
                rows.append((bits, sign_s, verify_s, encrypt_s, decrypt_s))

    if not rows:
        # Fallback: parse the verbose "Doing ... ops for 10s" blocks
        # Accumulate counts/time to compute ops/s (rarely needed; your summary lines exist)
        raise RuntimeError("Could not find RSA summary lines with ops/s. Ensure rsa_speed.txt includes the final summary table.")

    df = pd.DataFrame(rows, columns=["rsa_bits","sign_ops_s","verify_ops_s","encrypt_ops_s","decrypt_ops_s"]).drop_duplicates("rsa_bits")
    df = df.sort_values("rsa_bits")
    df["key_bytes"] = df["rsa_bits"] // 8
    for col in ["sign_ops_s","verify_ops_s","encrypt_ops_s","decrypt_ops_s"]:
        df[col.replace("_ops_s","_bytes_s")] = df[col] * df["key_bytes"]
    return df

# -------------- PLOTTING --------------
def plot_aes(df_aes: pd.DataFrame, out_png: Path):
    plt.figure()
    for name, grp in df_aes.groupby("cipher"):
        plt.plot(grp["size"], grp["throughput_bps"], marker="o", label=name)
    plt.xlabel("Block size (bytes)")
    plt.ylabel("Throughput (bytes/sec)")
    plt.title("AES throughput vs block size")
    plt.xscale("log", base=2)
    plt.yscale("log")
    plt.grid(True, which="both", linestyle="--", alpha=0.4)
    plt.legend()
    plt.tight_layout()
    plt.savefig(out_png)

def plot_rsa(df_rsa: pd.DataFrame, out_png: Path):
    x = df_rsa["key_bytes"]   # use bytes instead of bits
    plt.figure()
    plt.plot(x, df_rsa["sign_bytes_s"],   marker="o", label="sign (bytes/s)")
    plt.plot(x, df_rsa["verify_bytes_s"], marker="o", label="verify (bytes/s)")
    plt.plot(x, df_rsa["encrypt_bytes_s"],marker="o", label="encrypt (bytes/s)")
    plt.plot(x, df_rsa["decrypt_bytes_s"],marker="o", label="decrypt (bytes/s)")
    plt.xlabel("RSA Key Size (bytes)")
    plt.ylabel("Throughput (bytes/sec)")
    plt.title("RSA Throughput vs Key Size")
    plt.xscale("log", base=2)
    plt.yscale("log")
    plt.grid(True, which="both", linestyle="--", alpha=0.4)
    plt.legend()
    plt.tight_layout()
    plt.savefig(out_png)

def main():
    aes_text = AES_IN.read_text(encoding="utf-8", errors="ignore")
    rsa_text = RSA_IN.read_text(encoding="utf-8", errors="ignore")

    sizes, df_aes = parse_aes_summary(aes_text)
    df_rsa = parse_rsa_summary(rsa_text)

    # Save CSVs
    df_aes.sort_values(["cipher","size"]).to_csv("aes_throughput.csv", index=False)
    df_rsa.to_csv("rsa_throughput_converted.csv", index=False)

    # Plots
    plot_aes(df_aes, Path("aes_blocksize_vs_throughput.png"))
    plot_rsa(df_rsa, Path("rsa_keysize_vs_throughput.png"))

    print("Saved:")
    print(" - aes_blocksize_vs_throughput.png")
    print(" - rsa_keysize_vs_throughput.png")
    print(" - aes_throughput.csv")
    print(" - rsa_throughput_converted.csv")

if __name__ == "__main__":
    main()