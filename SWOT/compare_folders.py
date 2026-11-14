#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
compare_folders.py
Compara dos carpetas (p. ej. E: y F:) archivo por archivo.

  1) nombres que estan solo en una de las dos
  2) archivos con distinto tamano
  3) contenido: hash MD5 de todos los archivos comunes (--full) o de una muestra (--sample N)

Uso:
  python compare_folders.py E:/GEOGloWS/01_Simulated_Values/glofas F:/GEOGloWS/01_Simulated_Values/glofas --sample 2000
  python compare_folders.py E:/GEOGloWS/01_Simulated_Values/glofas F:/GEOGloWS/01_Simulated_Values/glofas --full
"""
import argparse
import hashlib
import os
import random
import time
from concurrent.futures import ThreadPoolExecutor


def listing(folder):
    out = {}
    with os.scandir(folder) as it:
        for e in it:
            if e.is_file():
                out[e.name] = e.stat().st_size
    return out


def md5(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("a")
    ap.add_argument("b")
    ap.add_argument("--sample", type=int, default=2000, help="archivos al azar para comparar contenido")
    ap.add_argument("--full", action="store_true", help="comparar el contenido de todos los archivos")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--out", default=None, help="CSV con las diferencias encontradas")
    a = ap.parse_args()

    t0 = time.time()
    A, B = listing(a.a), listing(a.b)
    only_a = sorted(set(A) - set(B))
    only_b = sorted(set(B) - set(A))
    common = sorted(set(A) & set(B))
    size_diff = [n for n in common if A[n] != B[n]]
    print(f"{a.a}: {len(A):,} archivos ({sum(A.values())/1e9:.2f} GB)")
    print(f"{a.b}: {len(B):,} archivos ({sum(B.values())/1e9:.2f} GB)")
    print(f"  solo en A: {len(only_a):,}   solo en B: {len(only_b):,}   comunes: {len(common):,}")
    print(f"  comunes con distinto tamano: {len(size_diff):,}")
    for n in (only_a[:5] + only_b[:5] + size_diff[:5]):
        print("   ", n)

    same_size = [n for n in common if A[n] == B[n]]
    check = same_size if a.full else random.Random(0).sample(same_size, min(a.sample, len(same_size)))
    print(f"\nComparando contenido (MD5) de {len(check):,} archivos ...")

    def cmp(n):
        return n, md5(os.path.join(a.a, n)) == md5(os.path.join(a.b, n))

    bad = []
    with ThreadPoolExecutor(a.threads) as ex:
        for i, (n, ok) in enumerate(ex.map(cmp, check), 1):
            if not ok:
                bad.append(n)
            if i % 5000 == 0:
                print(f"  {i:,} / {len(check):,}  [{(time.time()-t0)/60:.1f} min]", flush=True)
    print(f"  contenido distinto: {len(bad):,}")
    for n in bad[:10]:
        print("   ", n)

    if a.out:
        with open(a.out, "w") as f:
            f.write("archivo,problema\n")
            for n in only_a:
                f.write(f"{n},solo_en_A\n")
            for n in only_b:
                f.write(f"{n},solo_en_B\n")
            for n in size_diff:
                f.write(f"{n},tamano_distinto\n")
            for n in bad:
                f.write(f"{n},contenido_distinto\n")

    ok = not (only_a or only_b or size_diff or bad)
    print(f"\n{'IGUALES' if ok else 'HAY DIFERENCIAS'}  ({(time.time()-t0)/60:.1f} min)")


if __name__ == "__main__":
    main()
