import os
import sys
import threading
import time
import webbrowser
from pathlib import Path
import httpx
import uvicorn
from fastapi.responses import FileResponse

# Garante que o Python localize a pasta backend mesmo dentro do executável PyInstaller
if getattr(sys, "frozen", False):
    BASE_DIR = Path(sys._MEIPASS)
    APP_DIR = Path(sys.executable).parent
else:
    BASE_DIR = Path(__file__).resolve().parent
    APP_DIR = BASE_DIR

sys.path.insert(0, str(BASE_DIR / "backend"))

import main as backend_app  # Importa a API principal

# Pasta local onde ficam os arquivos .parquet (ao lado do .exe)
PASTA_DADOS = APP_DIR / "dados_offline"
PASTA_DADOS.mkdir(exist_ok=True)

ARQUIVOS_PARQUET = {
    "car_pr.parquet": backend_app.URL_CAR_PARQUET,
    "prodes_pr.parquet": backend_app.URL_PRODES_PARQUET,
    "ucs_pr.parquet": backend_app.URL_UCS_PARQUET,
}

def preparar_bases_locais():
    print("\n============================================================")
    print("  CRESOL - CONSULTA PRODES & UCs (MODO OFFLINE / LOCAL)")
    print("============================================================")
    for nome_arq, url_remota in ARQUIVOS_PARQUET.items():
        destino = PASTA_DADOS / nome_arq
        if not destino.exists() or destino.stat().st_size == 0:
            print(f"[*] Baixando base inicial {nome_arq} (apenas na 1ª execução)...")
            try:
                with httpx.stream("GET", url_remota, follow_redirects=True, timeout=120.0) as r:
                    r.raise_for_status()
                    with open(destino, "wb") as f:
                        for chunk in r.iter_bytes(chunk_size=1024 * 256):
                            f.write(chunk)
                print(f"[OK] {nome_arq} salvo em {destino}")
            except Exception as e:
                print(f"[AVISO] Não foi possível baixar {nome_arq}: {e}")
        else:
            print(f"[OK] Base local carregada: {nome_arq}")

    # Redireciona o backend para ler direto do disco local (sem internet)
    if (PASTA_DADOS / "car_pr.parquet").exists():
        backend_app.URL_CAR_PARQUET = str(PASTA_DADOS / "car_pr.parquet").replace("\\", "/")
    if (PASTA_DADOS / "prodes_pr.parquet").exists():
        backend_app.URL_PRODES_PARQUET = str(PASTA_DADOS / "prodes_pr.parquet").replace("\\", "/")
    if (PASTA_DADOS / "ucs_pr.parquet").exists():
        backend_app.URL_UCS_PARQUET = str(PASTA_DADOS / "ucs_pr.parquet").replace("\\", "/")

# Serve o próprio index.html na rota /app para abrir no navegador local
@backend_app.app.get("/app")
def servir_interface_local():
    return FileResponse(BASE_DIR / "index.html")

def abrir_navegador():
    time.sleep(1.5)
    webbrowser.open("http://127.0.0.1:8000/app")

if __name__ == "__main__":
    preparar_bases_locais()
    print("\n[*] Iniciando servidor local em http://127.0.0.1:8000/app ...")
    print("[*] Feche esta janela preta apenas quando encerrar o uso.\n")
    threading.Thread(target=abrir_navegador, daemon=True).start()
    uvicorn.run(backend_app.app, host="127.0.0.1", port=8000, log_level="warning")
