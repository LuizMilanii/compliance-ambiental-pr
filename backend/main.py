import asyncio
import hashlib
import json
import re
import urllib.parse
from datetime import datetime, timezone, timedelta
import duckdb
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from shapely import force_2d, from_wkb
from shapely.geometry import shape, mapping
from shapely.ops import transform, unary_union
from shapely.validation import make_valid
import pyproj

app = FastAPI(title="Consulta Prodes & UCs - Crédito Direcionado Horizonte (Cresol)")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Conexão DuckDB otimizada para contêineres de 512MB RAM
con = duckdb.connect(database=":memory:")
con.execute("INSTALL spatial; LOAD spatial;")
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET max_memory = '380MB';")
con.execute("SET enable_http_metadata_cache = false;")

URL_CAR_PARQUET = "https://github.com/LuizMilanii/compliance-ambiental-pr/releases/download/v1.0/car_pr.parquet"
URL_PRODES_PARQUET = "https://github.com/LuizMilanii/compliance-ambiental-pr/releases/download/v1.0/prodes_pr.parquet"
URL_UCS_PARQUET = "https://github.com/LuizMilanii/compliance-ambiental-pr/releases/download/v1.0/ucs_pr.parquet"

# Endpoints Oficiais Online do CAR
URL_SICAR_WFS = "https://geoserver.car.gov.br/geoserver/sicar/wfs"
URL_GEOPR_REST = "https://geopr.iat.pr.gov.br/server/rest/services/Hosted/Cadastro_Ambiental_Rural_CAR_Base_Geo/FeatureServer/0/query"

# Projeção UTM 22S para cálculo preciso de áreas no Paraná
proj_wgs84 = pyproj.CRS("EPSG:4326")
proj_utm_pr = pyproj.CRS("EPSG:31982")
transformer = pyproj.Transformer.from_crs(proj_wgs84, proj_utm_pr, always_xy=True).transform

def calcular_area_ha(geom):
    try:
        geom_utm = transform(transformer, geom)
        return round(geom_utm.area / 10000.0, 4)
    except Exception:
        return 0.0

TABELA_MF_PR = {
    "CURITIBA": 10.0, "ITAPERUCU": 12.0, "ALMIRANTE TAMANDARE": 10.0,
    "RIO BRANCO DO SUL": 12.0, "COLOMBO": 10.0, "SAO JOSE DOS PINHAIS": 12.0,
    "PONTA GROSSA": 18.0, "CASTRO": 20.0, "IRATI": 18.0, "ARAPOTI": 18.0,
    "JAGUARIAIVA": 20.0, "GUARAPUAVA": 24.0, "PRUDENTOPOLIS": 18.0,
    "LONDRINA": 18.0, "MARINGA": 18.0, "CASCAVEL": 18.0, "TOLEDO": 18.0,
    "FOZ DO IGUACU": 16.0, "UMUARAMA": 20.0, "PARANAVAI": 20.0,
    "CAMPO MOURAO": 18.0, "PATO BRANCO": 18.0, "FRANCISCO BELTRAO": 18.0,
    "UNIAO DA VITORIA": 18.0, "CAMPO LARGO": 18.0, "ARAUCARIA": 18.0,
    "BALSA NOVA": 18.0, "LAPA": 18.0, "PALMEIRA": 20.0
}
MF_PADRAO_PR = 18.0

def obter_modulo_fiscal(nome_municipio: str) -> float:
    if not nome_municipio:
        return MF_PADRAO_PR
    mun_norm = re.sub(r"[^A-Z]", "", nome_municipio.upper())
    for k, v in TABELA_MF_PR.items():
        if k in mun_norm or mun_norm in k:
            return v
    return MF_PADRAO_PR

def gerar_variacoes_car(entrada: str):
    limpo = re.sub(r"[^A-Z0-9]", "", entrada.upper())
    if not limpo:
        return []
    candidatos = [limpo, entrada.strip().upper()]
    limpo_pr = limpo if limpo.startswith("PR") else "PR" + limpo
    candidatos.append(limpo_pr)
    if len(limpo_pr) == 41:
        candidatos.append(f"{limpo_pr[:2]}-{limpo_pr[2:9]}-{limpo_pr[9:]}")
    return list(set(candidatos))

def normalizar_car_hifenizado(entrada: str) -> str:
    limpo = re.sub(r"[^A-Z0-9]", "", entrada.upper())
    if not limpo.startswith("PR"):
        limpo = "PR" + limpo
    if len(limpo) == 41:
        return f"{limpo[:2]}-{limpo[2:9]}-{limpo[9:]}"
    return entrada.strip().upper()

def mapear_status_car(raw_status: str) -> str:
    s = str(raw_status or "").strip().upper()
    mapa = {
        "AT": "Ativo (AT)",
        "PE": "Pendente (PE)",
        "SU": "Suspenso (SU)",
        "CA": "Cancelado (CA)"
    }
    return mapa.get(s, s if s else "Ativo / Declarado")

async def buscar_car_online(cod_car: str):
    cod_padrao = normalizar_car_hifenizado(cod_car)
    headers = {"User-Agent": "Mozilla/5.0 (Compliance-Cresol-PR/2.0)"}

    async with httpx.AsyncClient(verify=False, timeout=12.0, follow_redirects=True, headers=headers) as client:
        # 1. GeoServer WFS Oficial do SICAR (Tempo Real)
        cql = urllib.parse.quote(f"cod_imovel='{cod_padrao}'")
        wfs_url = (
            f"{URL_SICAR_WFS}?service=WFS&version=1.0.0&request=GetFeature"
            f"&typeName=sicar:sicar_imoveis_pr&outputFormat=application/json"
            f"&srsName=EPSG:4326&CQL_FILTER={cql}"
        )
        try:
            resp = await client.get(wfs_url)
            if resp.status_code == 200 and "features" in resp.text:
                data = resp.json()
                feats = data.get("features", [])
                if feats:
                    feat = feats[0]
                    props = feat.get("properties", {})
                    geom = make_valid(force_2d(shape(feat["geometry"])))
                    area_val = float(props.get("num_area") or props.get("area_ha") or calcular_area_ha(geom))
                    return {
                        "cod_imovel": props.get("cod_imovel") or cod_padrao,
                        "municipio": props.get("nom_municipio") or props.get("municipio") or "Paraná",
                        "uf": props.get("cod_estado") or "PR",
                        "area_ha": round(area_val, 4),
                        "situacao_car": mapear_status_car(props.get("ind_status") or props.get("situacao")),
                        "geom": geom,
                        "geojson_str": json.dumps(mapping(geom)),
                        "fonte": "SICAR Federal Online (Tempo Real)"
                    }
        except Exception as e:
            print(f"Aviso SICAR WFS: {str(e)}")

        # 2. Portal GeoPR (IAT/PR REST)
        where_clause = urllib.parse.quote(f"cod_imovel='{cod_padrao}'")
        geopr_url = f"{URL_GEOPR_REST}?where={where_clause}&outFields=*&outSR=4326&f=geojson"
        try:
            resp_pr = await client.get(geopr_url)
            if resp_pr.status_code == 200 and "features" in resp_pr.text:
                data_pr = resp_pr.json()
                feats_pr = data_pr.get("features", [])
                if feats_pr:
                    feat = feats_pr[0]
                    props = feat.get("properties", {})
                    geom = make_valid(force_2d(shape(feat["geometry"])))
                    area_val = float(props.get("num_area") or props.get("area_ha") or calcular_area_ha(geom))
                    return {
                        "cod_imovel": props.get("cod_imovel") or cod_padrao,
                        "municipio": props.get("nom_municipio") or props.get("municipio") or "Paraná",
                        "uf": "PR",
                        "area_ha": round(area_val, 4),
                        "situacao_car": mapear_status_car(props.get("ind_status") or props.get("situacao")),
                        "geom": geom,
                        "geojson_str": json.dumps(mapping(geom)),
                        "fonte": "Portal GeoPR / IAT-PR Online"
                    }
        except Exception as e:
            print(f"Aviso GeoPR REST: {str(e)}")

    return None

def classificar_esfera_uc(esfera_raw: str, nome_raw: str) -> str:
    txt = f"{esfera_raw} {nome_raw}".upper()
    if "ESTADUAL" in txt or "ESTADUAIS" in txt or "IAT" in txt:
        return "Estadual"
    if "MUNICIPAL" in txt or "MUNICIPAIS" in txt:
        return "Municipal"
    return "Federal"

def classificar_grupo_uc(grupo_raw: str, nome_raw: str) -> tuple[str, bool]:
    g = str(grupo_raw).strip().upper()
    n = str(nome_raw).strip().upper()
    if g == "PI" or "INTEGRAL" in g:
        return "Proteção Integral (PI)", True
    if g == "US" or "SUSTENT" in g:
        return "Uso Sustentável (US)", False
    if any(k in n for k in ["PARQUE NACIONAL", "PARQUE ESTADUAL", "ESTAÇÃO ECOLÓGICA", "ESTACAO ECOLOGICA", "RESERVA BIOLÓGICA", "RESERVA BIOLOGICA", "REFÚGIO", "REFUGIO", "MONUMENTO NATURAL"]):
        return "Proteção Integral (PI)", True
    if any(k in n for k in ["APA ", "ÁREA DE PROTEÇÃO AMBIENTAL", "AREA DE PROTECAO AMBIENTAL", "FLORESTA NACIONAL", "FLORESTA ESTADUAL", "FLONA", "ARIE", "RESERVA EXTRATIVISTA", "RDS", "RPPN"]):
        return "Uso Sustentável (US)", False
    return str(grupo_raw).strip() or "Não Especificado", False

@app.get("/")
def health_check():
    return {
        "status": "operacional",
        "modo_car": "Online (SICAR WFS + GeoPR) com Fallback Parquet",
        "camadas": ["SICAR Online", "PRODES >= 2004", "UCs Federais (28)", "UCs Estaduais (74)", "CNUC/MMA", "IBAMA"]
    }

@app.get("/consultar/{cod_car:path}")
async def consultar_car(cod_car: str):
    variacoes = gerar_variacoes_car(cod_car)
    if not variacoes:
        raise HTTPException(status_code=400, detail="Código de CAR inválido.")

    # 1. Busca Online no SICAR / GeoPR primeiro
    dados_car = await buscar_car_online(cod_car)

    # 1B. Fallback automático para o Parquet
    if not dados_car:
        placeholders = ", ".join(["?"] * len(variacoes))
        query_car = f"""
            SELECT cod_imovel, municipio, uf, area_ha, ST_AsGeoJSON(ST_GeomFromWKB(geom)) as geojson
            FROM read_parquet('{URL_CAR_PARQUET}')
            WHERE cod_imovel IN ({placeholders})
               OR UPPER(cod_imovel) IN ({placeholders})
            LIMIT 1;
        """
        try:
            res = con.execute(query_car, variacoes + [v.upper() for v in variacoes]).fetchone()
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Erro ao consultar base do CAR: {str(e)}")

        if not res:
            raise HTTPException(
                status_code=404,
                detail="CAR não localizado no SICAR Online nem na base estadual do Paraná. Verifique a digitação do recibo."
            )

        cod_imovel, municipio, uf, area_ha, geojson_str = res
        car_geom = make_valid(force_2d(shape(json.loads(geojson_str))))
        dados_car = {
            "cod_imovel": cod_imovel,
            "municipio": municipio,
            "uf": uf,
            "area_ha": area_ha,
            "situacao_car": "Base Estadual (Contingência)",
            "geom": car_geom,
            "geojson_str": geojson_str,
            "fonte": "Base Estadual Cache (Contingência)"
        }

    cod_imovel = dados_car["cod_imovel"]
    municipio = dados_car["municipio"]
    uf = dados_car["uf"]
    area_ha = dados_car["area_ha"]
    situacao_car = dados_car["situacao_car"]
    fonte_car = dados_car["fonte"]
    car_geom = dados_car["geom"]
    geojson_str = dados_car["geojson_str"]
    minx, miny, maxx, maxy = car_geom.bounds

    # 2. Cálculo de Módulos Fiscais
    mf_ha = obter_modulo_fiscal(municipio)
    qtd_mf = round(area_ha / mf_ha, 2)

    if qtd_mf > 15.0:
        porte = "Superior a 15 módulos fiscais (Grande Propriedade)"
        alinea = "Alínea 'a'"
        vigencia = "04 de janeiro de 2027"
    elif qtd_mf > 4.0:
        porte = "Superior a 4 e de até 15 módulos fiscais (Média Propriedade)"
        alinea = "Alínea 'b'"
        vigencia = "1º de julho de 2027"
    else:
        porte = "De até 4 módulos fiscais (Pequena Propriedade / Minifúndio)"
        alinea = "Alínea 'c'"
        vigencia = "03 de janeiro de 2028"

    # 3. Consulta PRODES Parquet Otimizada por BBOX numérico
    query_prodes = f"""
        SELECT ano, ST_AsGeoJSON(ST_GeomFromWKB(geom))
        FROM read_parquet('{URL_PRODES_PARQUET}')
        WHERE xmax >= {minx} AND xmin <= {maxx}
          AND ymax >= {miny} AND ymin <= {maxy};
    """

    prodes_features_mapa = []
    prodes_pos_2019_geoms = []
    prodes_pre_2019_geoms = []
    anos_pos_2019 = set()
    anos_pre_2019 = set()

    try:
        for ano_val, geojson_p in con.execute(query_prodes).fetchall():
            ano_int = int(float(ano_val)) if ano_val is not None else None
            if ano_int is not None and ano_int < 2004:
                continue

            geom_p = make_valid(force_2d(shape(json.loads(geojson_p))))
            if car_geom.intersects(geom_p):
                inter = car_geom.intersection(geom_p)
                if not inter.is_empty:
                    if inter.geom_type == "GeometryCollection":
                        polys = [g for g in inter.geoms if g.geom_type in ["Polygon", "MultiPolygon"]]
                        inter = unary_union(polys) if polys else None

                    if inter and not inter.is_empty:
                        area_fracao = calcular_area_ha(inter)
                        if area_fracao > 0.0001:
                            eh_pos_2019 = bool(ano_int and ano_int >= 2020)
                            if eh_pos_2019:
                                prodes_pos_2019_geoms.append(inter)
                                anos_pos_2019.add(ano_int)
                            else:
                                prodes_pre_2019_geoms.append(inter)
                                if ano_int:
                                    anos_pre_2019.add(ano_int)

                            prodes_features_mapa.append({
                                "type": "Feature",
                                "geometry": mapping(inter),
                                "properties": {
                                    "ano": ano_int if ano_int else "2004+",
                                    "area_ha": area_fracao,
                                    "pos_2019": eh_pos_2019
                                }
                            })
    except Exception as e:
        print(f"Aviso PRODES: {str(e)}")

    # 4. Consulta Unidades de Conservação + Plano de Manejo (CNUC/MMA)
    cols_uc = [
        r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{URL_UCS_PARQUET}')").fetchall()
    ]
    tem_col_pm = "plano_manejo" in cols_uc

    if tem_col_pm:
        query_ucs = f"""
            SELECT nome_uc, grupo_uc, esfera_uc, plano_manejo, geom
            FROM read_parquet('{URL_UCS_PARQUET}')
            WHERE xmax >= {minx} AND xmin <= {maxx}
              AND ymax >= {miny} AND ymin <= {maxy};
        """
    else:
        query_ucs = f"""
            SELECT nome_uc, grupo_uc, esfera_uc, 'Consultar CNUC' as plano_manejo, geom
            FROM read_parquet('{URL_UCS_PARQUET}')
            WHERE xmax >= {minx} AND xmin <= {maxx}
              AND ymax >= {miny} AND ymin <= {maxy};
        """

    ucs_features_mapa = []
    ucs_federais = []
    ucs_estaduais = []
    ucs_geoms_fed = []
    ucs_geoms_est = []
    tem_uc_protecao_integral = False

    try:
        rows_ucs = con.execute(query_ucs).fetchall()
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Erro ao ler base de UCs: {str(e)}")

    for nome_uc, grupo_uc, esfera_uc, plano_manejo, geom_wkb in rows_ucs:
        if not geom_wkb:
            continue
        geom_u = make_valid(force_2d(from_wkb(bytes(geom_wkb))))
        if car_geom.intersects(geom_u):
            inter_u = car_geom.intersection(geom_u)
            if not inter_u.is_empty:
                if inter_u.geom_type == "GeometryCollection":
                    polys = [g for g in inter_u.geoms if g.geom_type in ["Polygon", "MultiPolygon"]]
                    inter_u = unary_union(polys) if polys else None

                if inter_u and not inter_u.is_empty:
                    area_uc_ha = calcular_area_ha(inter_u)
                    if area_uc_ha > 0.0001:
                        nome_limpo = str(nome_uc).strip()
                        esfera_norm = classificar_esfera_uc(str(esfera_uc), nome_limpo)
                        grupo_label, eh_pi = classificar_grupo_uc(str(grupo_uc), nome_limpo)
                        pm_status = str(plano_manejo).strip() if plano_manejo else "Consultar CNUC"

                        if eh_pi:
                            tem_uc_protecao_integral = True

                        item_uc = {
                            "nome": nome_limpo,
                            "grupo": grupo_label,
                            "esfera": esfera_norm,
                            "area_sobreposta_ha": area_uc_ha,
                            "protecao_integral": eh_pi,
                            "plano_manejo": pm_status,
                            "url_cnuc": "https://cnuc.mma.gov.br/powerbi"
                        }

                        if esfera_norm == "Estadual":
                            ucs_estaduais.append(item_uc)
                            ucs_geoms_est.append(inter_u)
                        else:
                            ucs_federais.append(item_uc)
                            ucs_geoms_fed.append(inter_u)

                        geom_u_mapa = geom_u.simplify(0.0004, preserve_topology=True)
                        if geom_u_mapa.is_empty:
                            geom_u_mapa = geom_u

                        ucs_features_mapa.append({
                            "type": "Feature",
                            "geometry": mapping(geom_u_mapa),
                            "properties": {
                                "nome": nome_limpo,
                                "grupo": grupo_label,
                                "esfera": esfera_norm,
                                "area_ha": area_uc_ha,
                                "protecao_integral": eh_pi,
                                "plano_manejo": pm_status
                            }
                        })

    # 5. Consulta IBAMA (Embargos) com controle explícito de disponibilidade
    wfs_ibama_url = (
        "https://geoserver.ibama.gov.br/geoserver/wfs?"
        "service=WFS&version=1.0.0&request=GetFeature&typeName=ibama:embargos&"
        f"outputFormat=application/json&srsName=EPSG:4326&bbox={minx},{miny},{maxx},{maxy}"
    )
    ibama_intersect_geoms = []
    ibama_online = False
    async with httpx.AsyncClient(verify=False, timeout=15.0, follow_redirects=True) as client:
        try:
            resp_ibama = await client.get(wfs_ibama_url)
            if resp_ibama.status_code == 200 and "features" in resp_ibama.text:
                ibama_online = True
                for feat in resp_ibama.json().get("features", []):
                    geom_e = make_valid(force_2d(shape(feat["geometry"])))
                    if car_geom.intersects(geom_e):
                        inter = car_geom.intersection(geom_e)
                        if not inter.is_empty:
                            ibama_intersect_geoms.append(inter)
        except Exception:
            ibama_online = False

    # 6. Consolidação de Áreas
    def unificar_geometrias(geoms):
        if not geoms:
            return 0.0, []
        uniao = unary_union(geoms)
        area = calcular_area_ha(uniao)
        geojsons = [mapping(uniao)] if uniao.geom_type in ["Polygon", "MultiPolygon"] else []
        return area, geojsons

    area_ibama, geo_ibama = unificar_geometrias(ibama_intersect_geoms)
    area_pos_2019, _ = unificar_geometrias(prodes_pos_2019_geoms)
    area_pre_2019, _ = unificar_geometrias(prodes_pre_2019_geoms)
    area_prodes_total, _ = unificar_geometrias(prodes_pos_2019_geoms + prodes_pre_2019_geoms)
    area_ucs_fed, _ = unificar_geometrias(ucs_geoms_fed)
    area_ucs_est, _ = unificar_geometrias(ucs_geoms_est)

    # 7. Parecer Normativo Consolidado em Tópicos (MCR 2-9)
    car_cancelado_suspenso = any(k in situacao_car.upper() for k in ["CANCELADO", "SUSPENSO"])
    tem_embargo = area_ibama > 0.0
    tem_desmat_pos_2019 = area_pos_2019 > 0.0
    tem_uc_fed = len(ucs_federais) > 0
    tem_uc_est = len(ucs_estaduais) > 0
    tem_qualquer_uc = tem_uc_fed or tem_uc_est

    bloqueado = car_cancelado_suspenso or tem_embargo or tem_desmat_pos_2019 or tem_uc_protecao_integral
    topicos = []

    if car_cancelado_suspenso:
        topicos.append(f"<b>Situação Cadastral do CAR:</b> Irregular ({situacao_car}) — vedação de crédito rural pelo MCR 2-9, item 1.")

    if tem_embargo:
        topicos.append(f"<b>Embargo Federal (IBAMA):</b> Vigente sobre <b>{area_ibama} ha</b> — vedação imediata pelo MCR 2-9, item 2.")
    elif not ibama_online:
        topicos.append("<b>Embargos Federais (IBAMA):</b> Servidor WFS do IBAMA temporariamente instável — recomenda-se conferência complementar no portal público do IBAMA.")

    for u in ucs_federais:
        topicos.append(
            f"<b>Unidade de Conservação Federal:</b> {u['nome']} ({u['grupo']}) — "
            f"Sobreposição de <b>{u['area_sobreposta_ha']} ha</b> | Plano de Manejo (CNUC): <b>{u['plano_manejo']}</b> (MCR 2-9, item 4)."
        )

    for u in ucs_estaduais:
        topicos.append(
            f"<b>Unidade de Conservação Estadual:</b> {u['nome']} ({u['grupo']}) — "
            f"Sobreposição de <b>{u['area_sobreposta_ha']} ha</b> | Plano de Manejo (CNUC): <b>{u['plano_manejo']}</b> (MCR 2-9, item 4)."
        )

    if tem_desmat_pos_2019:
        topicos.append(
            f"<b>Supressão PRODES Pós-31/07/2019:</b> Detectada em <b>{area_pos_2019} ha</b> (anos: {sorted(list(anos_pos_2019))}) — "
            f"impedimento obrigatório a partir de <b>{vigencia}</b> para imóvel de {qtd_mf} MF ({alinea}, Res. CMN 5.303 / MCR 2-9, item 17)."
        )
    elif area_pre_2019 > 0.0:
        topicos.append(
            f"<b>Supressão PRODES Histórica (2004 a 31/07/2019):</b> Mapeada em <b>{area_pre_2019} ha</b> (anos: {sorted(list(anos_pre_2019))}) — "
            "anterior ao marco regulatório de 31/07/2019, sem caráter impeditivo."
        )

    if bloqueado:
        status_geral = "IMPEDIMENTO / RESTRIÇÃO SOCIOAMBIENTAL (MCR 2-9)"
        topicos.append("<b>Conclusão Regulatória:</b> Operação enquadrada em hipótese de vedação/impedimento socioambiental nos termos do MCR 2-9.")
    elif tem_qualquer_uc or not ibama_online:
        status_geral = "CONFORME COM RESSALVA — VERIFICAÇÃO COMPLEMENTAR (MCR 2-9)" if not tem_qualquer_uc else "CONFORME COM RESSALVA — UC DE USO SUSTENTÁVEL (MCR 2-9)"
        if tem_qualquer_uc:
            topicos.append("<b>Condicionante Operacional:</b> Imóvel apto mediante observância ao zoneamento e às regras do Plano de Manejo da unidade (CNUC/MMA).")
    else:
        status_geral = "IMÓVEL CONFORME (MCR 2-9)"
        if not topicos:
            topicos.append("<b>Verificação Ambiental:</b> Nenhum embargo do IBAMA, supressão PRODES (≥ 2004) ou sobreposição com Unidade de Conservação Federal ou Estadual foi localizado.")
        topicos.append("<b>Conclusão Regulatória:</b> Imóvel apto para contratação de crédito rural sob a ótica socioambiental do MCR 2-9.")

    descricao_impedimento = " ".join([re.sub(r"<[^>]+>", "", t) for t in topicos])

    # 8. Carimbo Temporal (Brasília UTC-3) e Hash de Autenticidade para Auditoria
    tz_br = timezone(timedelta(hours=-3))
    agora_br = datetime.now(tz_br)
    timestamp_str = agora_br.strftime("%d/%m/%Y às %H:%M:%S (BRT)")
    assinatura_raw = f"{cod_imovel}|{area_ha}|{status_geral}|{agora_br.isoformat()}".encode("utf-8")
    hash_auditoria = hashlib.sha256(assinatura_raw).hexdigest()[:16].upper()

    return {
        "status": "sucesso",
        "dados": {
            "cod_imovel": cod_imovel,
            "municipio": municipio,
            "uf": uf,
            "area_declarada_ha": area_ha,
            "situacao_car": situacao_car,
            "fonte_car": fonte_car,
            "auditoria": {
                "timestamp": timestamp_str,
                "hash_autenticidade": f"CRESOL-{hash_auditoria}"
            },
            "enquadramento_mcr_17": {
                "modulo_fiscal_municipio_ha": mf_ha,
                "qtd_modulos_fiscais": qtd_mf,
                "classificacao_porte": porte,
                "alinea_resolucao": alinea,
                "data_inicio_exigencia": vigencia,
                "supressao_pos_2019_detectada": tem_desmat_pos_2019,
                "area_supressao_pos_2019_ha": area_pos_2019,
                "anos_pos_2019": sorted(list(anos_pos_2019)),
                "area_supressao_historica_pre_2019_ha": area_pre_2019,
                "anos_pre_2019": sorted(list(anos_pre_2019))
            },
            "parecer_normativo": {
                "bloqueio_credito": bloqueado,
                "status_conclusivo": status_geral,
                "topicos_fundamentacao": topicos,
                "descricao_detalhada": descricao_impedimento
            },
            "embargo_ibama": {
                "online": ibama_online,
                "bloqueado": tem_embargo,
                "area_sobreposta_ha": area_ibama,
                "geometrias": geo_ibama
            },
            "unidades_conservacao": {
                "detectada": tem_qualquer_uc,
                "protecao_integral": tem_uc_protecao_integral,
                "federais": {
                    "detectada": tem_uc_fed,
                    "area_total_ha": area_ucs_fed,
                    "lista": ucs_federais
                },
                "estaduais": {
                    "detectada": tem_uc_est,
                    "area_total_ha": area_ucs_est,
                    "lista": ucs_estaduais
                },
                "features": ucs_features_mapa
            },
            "desmatamento_prodes": {
                "detectado": area_prodes_total > 0.0,
                "area_total_ha": area_prodes_total,
                "features": prodes_features_mapa
            },
            "geojson_car": json.loads(geojson_str)
        }
    }
