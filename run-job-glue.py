import json
import boto3
import logging
import time

# Configuração de logs para monitoramento via CloudWatch
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    glue = boto3.client('glue')
    athena = boto3.client('athena')
    
    # --- CONFIGURAÇÕES (Ajuste conforme seu ambiente) ---
    GLUE_JOB_NAME = 'etl-b3' 
    DATABASE_NAME = 'db_b3'
    TABLE_NAME = 'raw'
    
    # Certifique-se de que este bucket existe e a Lambda tem acesso S3
    ATHENA_OUTPUT = 's3://b3-datalake-raw-henrique/querys_athena/' 
    
    # O WorkGroup 'primary' é o padrão da AWS, mas deve estar habilitado
    WORKGROUP = 'primary'

    try:
        # 1. ACIONAR O MSCK REPAIR TABLE
        # Isso sincroniza as partições do S3 com o Data Catalog
        logger.info(f"🔄 Sincronizando partições da tabela {TABLE_NAME} no Workgroup {WORKGROUP}...")
        
        repair_query = f"MSCK REPAIR TABLE {TABLE_NAME}"
        
        athena_response = athena.start_query_execution(
            QueryString=repair_query,
            QueryExecutionContext={'Database': DATABASE_NAME},
            ResultConfiguration={'OutputLocation': ATHENA_OUTPUT},
            WorkGroup=WORKGROUP
        )
        
        query_execution_id = athena_response['QueryExecutionId']
        logger.info(f"✅ Query de Repair enviada. ExecutionID: {query_execution_id}")
        
        # Aguarda 5 segundos para o Athena processar a atualização dos metadados
        # antes do Job do Glue tentar ler a tabela.
        time.sleep(5) 

        # 2. DISPARAR O GLUE JOB (Requisito do Tech Challenge)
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
        # Log detalhado do erro para facilitar o debug no CloudWatch
        logger.error(f"❌ Erro crítico no pipeline: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({
                'erro': str(e),
                'ajuda': 'Verifique se a Role da Lambda possui permissão ao Athena, Glue e ao bucket de logs S3.'
            })
        }