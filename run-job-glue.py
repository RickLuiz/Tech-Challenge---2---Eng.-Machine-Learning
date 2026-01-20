import json
import boto3
import logging
import time
import os

# Configuração de logs
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# --- LÓGICA DE AMBIENTE (LOCAL VS LAMBDA) ---
try:
    from dotenv import load_dotenv
    load_dotenv()
    logger.info("✅ Arquivo .env carregado localmente.")
except ImportError:
    logger.info("ℹ️ Usando variáveis de ambiente do sistema (Lambda).")

# --- CONFIGURAÇÕES VIA VARIÁVEIS DE AMBIENTE ---
# No VS Code, coloque estas chaves no seu .env. Na Lambda, coloque em 'Configuration'
GLUE_JOB_NAME = os.getenv('GLUE_JOB_NAME')
DATABASE_NAME = os.getenv('DATABASE_NAME')
TABLE_NAME = os.getenv('TABLE_NAME')
ATHENA_OUTPUT = os.getenv('ATHENA_OUTPUT')
AWS_REGION = os.getenv('AWS_REGION')
WORKGROUP = os.getenv('WORKGROUP')

def lambda_handler(event, context):
    # Inicializa os clientes com a região correta
    # Para o VS Code, ele usará as credenciais do 'aws configure'
    session = boto3.Session(region_name=AWS_REGION)
    glue = session.client('glue')
    athena = session.client('athena')

    try:
        # 1. ACIONAR O MSCK REPAIR TABLE
        # Essencial para o Glue "enxergar" as novas pastas/datas que a ingestão criou no S3
        logger.info(f"🔄 Sincronizando partições da tabela {TABLE_NAME}...")
        
        repair_query = f"MSCK REPAIR TABLE {TABLE_NAME}"
        
        athena_response = athena.start_query_execution(
            QueryString=repair_query,
            QueryExecutionContext={'Database': DATABASE_NAME},
            ResultConfiguration={'OutputLocation': ATHENA_OUTPUT},
            WorkGroup=WORKGROUP
        )
        
        query_execution_id = athena_response['QueryExecutionId']
        logger.info(f"✅ Query de Repair enviada. ExecutionID: {query_execution_id}")
        
        # Aguarda um tempo para os metadados serem atualizados no Data Catalog
        time.sleep(5) 

        # 2. DISPARAR O GLUE JOB
        logger.info(f"🚀 Disparando o Glue Job: {GLUE_JOB_NAME}...")
        
        glue_response = glue.start_job_run(
            JobName=GLUE_JOB_NAME
        )
        
        job_run_id = glue_response['JobRunId']
        logger.info(f"🔥 Job iniciado com sucesso! RunId: {job_run_id}")
        
        return {
            'statusCode': 200,
            'body': json.dumps({
                'status': 'Pipeline iniciado',
                'athena_query_id': query_execution_id,
                'glue_job_run_id': job_run_id
            })
        }
        
    except Exception as e:
        logger.error(f"❌ Erro crítico no pipeline: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({'erro': str(e)})
        }

# Para rodar no VS Code (teste local)
if __name__ == "__main__":
    print("Iniciando teste local do disparador...")
    lambda_handler(None, None)