import os
import io
import re
import pandas as pd
import yfinance as yf
import boto3
import requests
from datetime import datetime, timedelta

# ==========================
# CONFIGURAÇÕES (Via Variáveis de Ambiente Lambda)
# ==========================
S3_BUCKET = os.environ.get("S3_BUCKET")
CAMADA_RAW = os.environ.get("S3_PREFIX", "raw/b3")
START_DATE = "2025-01-01"
GLUE_CRAWLER_NAME = os.environ.get("GLUE_CRAWLER_NAME") # Nome do seu Crawler
GLUE_JOB_NAME = os.environ.get("GLUE_JOB_NAME")         # Nome do seu Job

# Inicialização de Clientes (Lambda já possui credenciais via IAM Role)
s3 = boto3.client("s3")
glue = boto3.client("glue")

def carregar_tickers_b3():
    url = "https://brapi.dev/api/quote/list"
    response = requests.get(url, timeout=30)
    data = response.json()
    padrao = re.compile(r"^[A-Z]{4}[3456]\.SA$")
    return [f"{item['stock']}.SA" for item in data.get("stocks", []) 
            if isinstance(item.get("stock"), str) and padrao.match(f"{item['stock']}.SA")]

def obter_ultima_data_geral_s3():
    response = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=f"{CAMADA_RAW}/", Delimiter='/')
    
    if "CommonPrefixes" not in response:
        return START_DATE

    datas = []
    for prefix in response["CommonPrefixes"]:
        pasta = prefix["Prefix"].split("/")[-2]
        if "data=" in pasta:
            datas.append(pasta.replace("data=", ""))
    
    if not datas:
        return START_DATE

    ultima_data = max(pd.to_datetime(datas))
    proxima_data = (ultima_data + timedelta(days=1)).strftime("%Y-%m-%d")
    return proxima_data

def salvar_dados_em_lote(df):
    if df.empty:
        return False

    df["Date"] = pd.to_datetime(df["Date"])
    df["data_str"] = df["Date"].dt.strftime("%Y-%m-%d")
    df.columns = [c.replace(" ", "") for c in df.columns]
    
    dados_enviados = False
    for data_particao, grupo in df.groupby("data_str"):
        grupo = grupo.copy()
        
        volume_col = "Volume" if "Volume" in grupo.columns else "volume"
        grupo[volume_col] = grupo[volume_col].fillna(0).astype("int64")

        output_df = pd.DataFrame({
            "ticker": grupo["ticker"].astype("string"),
            "open": grupo.get("Open", 0.0).astype("float64"),
            "high": grupo.get("High", 0.0).astype("float64"),
            "low": grupo.get("Low", 0.0).astype("float64"),
            "close": grupo.get("Close", 0.0).astype("float64"),
            "adj_close": grupo.get("AdjClose", grupo.get("Close", 0.0)).astype("float64"),
            "volume": grupo[volume_col]
        }).dropna(subset=["close"])

        if output_df.empty:
            continue

        buffer = io.BytesIO()
        output_df.to_parquet(buffer, index=False, engine="pyarrow", compression="snappy")

        ts = datetime.now().strftime("%H%M%S")
        key = f"{CAMADA_RAW}/data={data_particao}/dados_{ts}.parquet"

        s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buffer.getvalue())
        print(f"✔ Partição data={data_particao} enviada")
        dados_enviados = True
    
    return dados_enviados

def lambda_handler(event, context):
    try:
        tickers = carregar_tickers_b3()
        data_inicio = obter_ultima_data_geral_s3()
        hoje = datetime.now().strftime("%Y-%m-%d")

        if data_inicio > hoje:
            return {"statusCode": 200, "body": "Datalake já atualizado."}

        # Coleta (Limite de tempo da Lambda é importante aqui, sugere-se timeout de 15min)
        df_raw = yf.download(tickers=tickers, start=data_inicio, group_by='column', threads=True)

        if df_raw.empty:
            return {"statusCode": 200, "body": "Nenhum dado novo encontrado."}

        df_stacked = df_raw.stack(level=1, future_stack=True).reset_index()
        col_ticker = "level_1" if "level_1" in df_stacked.columns else "Ticker"
        if col_ticker in df_stacked.columns:
            df_stacked.rename(columns={col_ticker: "ticker"}, inplace=True)

        # Salva no S3
        sucesso = salvar_dados_em_lote(df_stacked)

        if sucesso:
            # 1. Dispara o Crawler para reconhecer as novas partições/colunas
            print(f"Iniciando Crawler: {GLUE_CRAWLER_NAME}")
            glue.start_crawler(Name=GLUE_CRAWLER_NAME)
            
            # Nota: Em produção, o Job deveria ser chamado por um trigger de sucesso do Crawler.
            # Aqui vamos apenas disparar o Job se o Crawler for rápido ou se você rodar o reparo no Job.
            print(f"Iniciando Job: {GLUE_JOB_NAME}")
            glue.start_job_run(JobName=GLUE_JOB_NAME)

        return {"statusCode": 200, "body": "Processamento concluído e Glue disparado."}

    except Exception as e:
        print(f"Erro: {str(e)}")
        return {"statusCode": 500, "body": str(e)}