import os
import requests
import pandas as pd
import awswrangler as wr
import boto3
import time
from datetime import datetime, timedelta

# Tenta carregar o .env apenas se o arquivo existir (ambiente local)
try:
    from dotenv import load_dotenv
    load_dotenv()
    print("✅ Arquivo .env carregado localmente.")
except ImportError:
    print("ℹ️ python-dotenv não instalado. Usando variáveis de ambiente do sistema (Lambda).")

# --- CONFIGURAÇÕES ---
S3_BUCKET = os.getenv("S3_BUCKET")
S3_PREFIX = os.getenv("S3_PREFIX", "raw")
API_KEY = os.getenv("ALPHAVANTAGE_API_KEY")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1") # Pode vir do .env também

# Sessão Boto3
my_session = boto3.Session(region_name=AWS_REGION)

def obter_ultima_data_s3():
    """Verifica no S3 qual a última data processada usando a sessão explícita"""
    path = f"s3://{S3_BUCKET}/{S3_PREFIX}/"
    try:
        # Passamos a sessão para o wrangler conseguir localizar o bucket na região certa
        partitions = wr.s3.list_directories(path, boto3_session=my_session)
        if not partitions:
            return datetime(2025, 1, 1)
        
        dates = [pd.to_datetime(p.split('=')[-1].replace('/', '')) for p in partitions]
        return max(dates) + timedelta(days=1)
    except Exception as e:
        print(f"ℹ️ S3 vazio ou inacessível ({e}). Iniciando em 01/01/2025.")
        return datetime(2025, 1, 1)

def extrair_b3_alpha_vantage(tickers, data_corte):
    df_list = []
    print(f"📅 Buscando dados posteriores a: {data_corte.strftime('%Y-%m-%d')}")
    
    for i, ticker in enumerate(tickers):
        symbol = f"{ticker.replace('.SA', '')}.SAO"
        print(f"📡 [{i+1}/{len(tickers)}] Extraindo {symbol}...", end=" ", flush=True)
        
        url = f'https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol={symbol}&apikey={API_KEY}&outputsize=compact'
        
        try:
            r = requests.get(url, timeout=20)
            data = r.json()
            
            if "Time Series (Daily)" in data:
                time_series = data["Time Series (Daily)"]
                df_temp = pd.DataFrame.from_dict(time_series, orient='index')
                df_temp.index.name = 'data'
                df_temp = df_temp.reset_index()
                
                df_temp['data'] = pd.to_datetime(df_temp['data'])
                df_temp = df_temp[df_temp['data'] >= data_corte]
                
                if not df_temp.empty:
                    df_temp.columns = ['data', 'open', 'high', 'low', 'close', 'volume']
                    df_temp['ticker'] = ticker.upper()
                    df_temp['adj_close'] = df_temp['close']
                    df_list.append(df_temp)
                    print(f"✅ {len(df_temp)} novos registros.", flush=True)
                else:
                    print("ℹ️ Já atualizado.", flush=True)
            else:
                print("⚠️ Limite atingido ou ticker não encontrado.", flush=True)
            
            # Delay para plano gratuito da Alpha Vantage
            time.sleep(12) 
            
        except Exception as e:
            print(f"❌ Falha: {e}", flush=True)
            
    return pd.concat(df_list, ignore_index=True) if df_list else pd.DataFrame()

def lambda_handler(event, context):
    ativos_principais = ["PETR4.SA", "VALE3.SA", "ITUB4.SA", "ABEV3.SA", "BBDC4.SA"]
    
    # 1. Verifica última data no S3
    data_corte = obter_ultima_data_s3()
    
    # 2. Extrai novos dados
    df = extrair_b3_alpha_vantage(ativos_principais, data_corte)
    
    if df.empty:
        print("✅ Datalake já está atualizado.")
        return {"statusCode": 200, "body": "Datalake atualizado"}

    # 3. Tratamento de tipos
    df['data'] = df['data'].dt.strftime('%Y-%m-%d')
    for col in ['open', 'high', 'low', 'close', 'adj_close']:
        df[col] = df[col].astype(float)
    df['volume'] = df['volume'].astype(int)
    df['ticker'] = df['ticker'].astype("string")

    # 4. Escrita no S3 com Sessão Explícita
    path_s3 = f"s3://{S3_BUCKET}/{S3_PREFIX}/"
    print(f"📤 Salvando em: {path_s3}")
    
    try:
        wr.s3.to_parquet(
            df=df,
            path=path_s3,
            dataset=True,
            partition_cols=["data"],
            mode="append",
            boto3_session=my_session  # <--- Garante a região correta no VS Code
        )
        print(f"✨ Ingestão concluída com sucesso!")
        return {"statusCode": 200, "body": "Ingestão concluída"}
    except Exception as e:
        print(f"❌ Erro S3: {e}")
        raise e

if __name__ == "__main__":
    lambda_handler(None, None)