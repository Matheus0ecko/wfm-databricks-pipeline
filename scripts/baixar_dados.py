"""Baixa os 12 meses de ligações (1999) do espelho da Universidade de Berna e descompacta.

Uso: python scripts/baixar_dados.py dados/raw
Fonte original: Technion SEE Lab, "Anonymous Bank" call center (uso acadêmico, citar a fonte).
"""
import io
import os
import sys
import urllib.request
import zipfile

BASE = ("https://www.math-stat.unibe.ch/unibe/portal/fak_naturwis/a_dept_math/a_dept_ms/"
        "content/e237483/e237655/e237803/e237840/e237842/")
FILES = {
    "January": "files237844", "February": "files237845", "March": "files237846",
    "April": "files237847", "May": "files285545", "June": "files237848",
    "July": "files237849", "August": "files237850", "September": "files237851",
    "October": "files237852", "November": "files237853", "December": "files237854",
}


def main(dest: str) -> None:
    os.makedirs(dest, exist_ok=True)
    for month, folder in FILES.items():
        target = os.path.join(dest, f"{month}.txt")
        if os.path.exists(target):
            continue
        with urllib.request.urlopen(f"{BASE}{folder}/{month}.txt_ger.zip", timeout=120) as r:
            with zipfile.ZipFile(io.BytesIO(r.read())) as z:
                # extrai só o .txt esperado, ignorando __MACOSX e qualquer outro caminho
                with z.open(f"{month}.txt") as src, open(target, "wb") as dst:
                    dst.write(src.read())
        print(f"ok {month}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "dados/raw")
