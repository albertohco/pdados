"""
DAG Airflow: Extrair dados do PostgreSQL (ERP) e escrever no MinIO (Data Lake)
Padrão: incremental load com particionamento por data em Parquet

Faz:
1. Extrai dados incrementais de tabela no Postgres (usando watermark)
2. Converte para Parquet com particionamento por data
3. Faz upload para MinIO bucket 'data-lake' com estrutura raw/erp/...
4. Registra metadados e logs
"""

from datetime import datetime, timedelta
from typing import List
import logging
import os
import pandas as pd
import pyarrow.parquet as pq
from io import BytesIO
import boto3

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable, Connection
from airflow.exceptions import AirflowException

logger = logging.getLogger(__name__)

# ==============================================================================
# Default DAG Arguments
# ==============================================================================
default_args = {
    'owner': 'data-engineering',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email': ['data-alerts@company.com'],
    'email_on_failure': True,
    'email_on_retry': False,
}

# ==============================================================================
# DAG Definition
# ==============================================================================
with DAG(
    dag_id='erp_to_datalake_incremental',
    description='Extract ERP PostgreSQL data to MinIO Data Lake (Parquet)',
    schedule_interval='0 2 * * *',  # 2 AM daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['erp', 'datalake', 'minio'],
) as dag:

    # ===========================================================================
    # Configuration / Variables
    # ===========================================================================
    ERP_CONN_ID = 'erp_postgres'
    MINIO_CONN_ID = 'minio_s3'
    MINIO_BUCKET = os.getenv('MINIO_BUCKET', 'data-lake')
    MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'http://minio:9000')
    
    # Tabelas a extrair (adicione conforme necessário)
    TABLES_CONFIG = {
        'public.customers': {
            'incremental_col': 'updated_at',
            'partition_col': 'updated_at',
            'format': 'parquet',
        },
        'public.orders': {
            'incremental_col': 'created_at',
            'partition_col': 'created_at',
            'format': 'parquet',
        },
        'public.products': {
            'incremental_col': 'updated_at',
            'partition_col': 'updated_at',
            'format': 'parquet',
        },
    }

    # ===========================================================================
    # Python Functions (Business Logic)
    # ===========================================================================

    def get_watermark(table_name: str, incremental_col: str) -> datetime:
        """
        Recupera a data da última ingestão bem-sucedida (watermark).
        Em produção, armazene em Postgres ou Redis.
        Por enquanto, retorna 7 dias atrás por padrão.
        """
        try:
            # TODO: Recuperar do Postgres table de controle (Data Catalog)
            watermark = datetime.now() - timedelta(days=7)
            logger.info(f"Watermark for {table_name}: {watermark}")
            return watermark
        except Exception as e:
            logger.warning(f"Watermark not found for {table_name}, using 7 days ago: {e}")
            return datetime.now() - timedelta(days=7)

    def extract_from_postgres(
        table_name: str,
        incremental_col: str,
        watermark: datetime,
        conn_id: str = ERP_CONN_ID,
        **context
    ) -> dict:
        """
        Extrai dados incremental de uma tabela Postgres.
        """
        try:
            pg_hook = PostgresHook(postgres_conn_id=conn_id)
            
            # Query incremental usando watermark
            query = f"""
                SELECT *
                FROM {table_name}
                WHERE {incremental_col} >= '{watermark.isoformat()}'
                ORDER BY {incremental_col}
            """
            
            logger.info(f"Executing query for {table_name}:\n{query}")
            df = pg_hook.get_pandas_df(sql=query)
            
            row_count = len(df)
            logger.info(f"Extracted {row_count} rows from {table_name}")
            
            # Armazenar no XCom para próximas tasks
            context['task_instance'].xcom_push(
                key=f'{table_name}_extracted',
                value={
                    'row_count': row_count,
                    'dataframe_path': f'/tmp/{table_name.replace(".", "_")}_extracted.parquet',
                    'watermark': watermark.isoformat(),
                }
            )
            
            # Salvar localmente temporariamente
            temp_path = f'/tmp/{table_name.replace(".", "_")}_extracted.parquet'
            df.to_parquet(temp_path, index=False, engine='pyarrow')
            
            return {'table': table_name, 'rows': row_count, 'status': 'success'}
            
        except Exception as e:
            logger.error(f"Error extracting from {table_name}: {e}", exc_info=True)
            raise AirflowException(f"Extraction failed for {table_name}: {e}")

    def transform_to_partitioned_parquet(
        table_name: str,
        partition_col: str,
        **context
    ) -> dict:
        """
        Transforma dados em Parquet particionado por data.
        """
        try:
            # Recuperar dados do XCom
            ti = context['task_instance']
            extraction_info = ti.xcom_pull(
                task_ids=f'process_tables.extract_{table_name.replace(".", "_")}',
                key=f'{table_name}_extracted'
            )
            
            temp_path = extraction_info['dataframe_path']
            df = pd.read_parquet(temp_path)
            
            # Garantir que a coluna de partição é datetime
            df[partition_col] = pd.to_datetime(df[partition_col])
            
            # Extrair ano/mês/dia para partição
            df['year'] = df[partition_col].dt.year
            df['month'] = df[partition_col].dt.month
            df['day'] = df[partition_col].dt.day
            
            # Salvar como parquet particionado
            partitioned_path = f'/tmp/{table_name.replace(".", "_")}_partitioned'
            df.to_parquet(
                partitioned_path,
                partition_cols=['year', 'month', 'day'],
                engine='pyarrow',
                index=False,
            )
            
            logger.info(f"Partitioned Parquet saved to {partitioned_path}")
            
            ti.xcom_push(
                key=f'{table_name}_transformed',
                value={'partitioned_path': partitioned_path}
            )
            
            return {'table': table_name, 'status': 'transformed'}
            
        except Exception as e:
            logger.error(f"Error transforming {table_name}: {e}", exc_info=True)
            raise AirflowException(f"Transform failed for {table_name}: {e}")

    def upload_to_minio(
        table_name: str,
        conn_id: str = MINIO_CONN_ID,
        bucket: str = MINIO_BUCKET,
        **context
    ) -> dict:
        """
        Faz upload de dados particionados para MinIO usando boto3.
        Respeita estrutura: raw/erp/<schema>/<table>/year=.../month=.../day=...
        """
        try:
            ti = context['task_instance']
            transform_info = ti.xcom_pull(
                task_ids=f'process_tables.transform_{table_name.replace(".", "_")}',
                key=f'{table_name}_transformed'
            )
            
            partitioned_path = transform_info['partitioned_path']
            
            # Estrutura MinIO: raw/erp/schema/table/year=YYYY/month=MM/day=DD/part.parquet
            schema, table = table_name.split('.')
            s3_prefix = f"raw/erp/{schema}/{table}"
            
            # Conectar ao MinIO via boto3
            conn = Connection.get_connection_from_secrets(conn_id)
            
            s3_client = boto3.client(
                's3',
                endpoint_url=MINIO_ENDPOINT,
                aws_access_key_id=conn.login,
                aws_secret_access_key=conn.password,
                region_name='us-east-1'
            )
            
            # Upload recursivo de todos os partições
            upload_count = 0
            for root, dirs, files in os.walk(partitioned_path):
                for file in files:
                    local_file = os.path.join(root, file)
                    # Manter estrutura de partição
                    relative_path = os.path.relpath(local_file, partitioned_path)
                    s3_key = f"{s3_prefix}/{relative_path}"
                    
                    with open(local_file, 'rb') as f:
                        s3_client.upload_fileobj(f, bucket, s3_key)
                    
                    upload_count += 1
                    logger.info(f"Uploaded {s3_key} to MinIO")
            
            # Salvar flag _SUCCESS para sinalizar completude
            success_flag = f"{s3_prefix}/_SUCCESS"
            s3_client.put_object(
                Bucket=bucket,
                Key=success_flag,
                Body=f"Completed at {datetime.now().isoformat()}".encode('utf-8'),
            )
            
            logger.info(f"Uploaded {upload_count} files for {table_name} to MinIO")
            
            ti.xcom_push(
                key=f'{table_name}_uploaded',
                value={'upload_count': upload_count, 's3_prefix': s3_prefix}
            )
            
            return {'table': table_name, 'uploaded_files': upload_count, 'status': 'success'}
            
        except Exception as e:
            logger.error(f"Error uploading {table_name} to MinIO: {e}", exc_info=True)
            raise AirflowException(f"Upload failed for {table_name}: {e}")

    def cleanup_temporary_files(**context) -> dict:
        """
        Remove arquivos temporários.
        """
        import shutil
        try:
            for table_name in TABLES_CONFIG.keys():
                temp_file = f'/tmp/{table_name.replace(".", "_")}_extracted.parquet'
                temp_dir = f'/tmp/{table_name.replace(".", "_")}_partitioned'
                
                if os.path.exists(temp_file):
                    os.remove(temp_file)
                    logger.info(f"Removed temp file: {temp_file}")
                
                if os.path.exists(temp_dir):
                    shutil.rmtree(temp_dir)
                    logger.info(f"Removed temp dir: {temp_dir}")
            
            return {'status': 'cleaned', 'timestamp': datetime.now().isoformat()}
        except Exception as e:
            logger.error(f"Error cleaning up files: {e}", exc_info=True)
            raise AirflowException(f"Cleanup failed: {e}")

    def log_dag_run_metadata(**context) -> dict:
        """
        Log metadados da execução para auditoria.
        """
        ti = context['task_instance']
        dag_run = context['dag_run']
        
        metadata = {
            'dag_id': context['dag'].dag_id,
            'dag_run_id': dag_run.run_id,
            'execution_date': dag_run.execution_date.isoformat(),
            'start_date': dag_run.start_date.isoformat() if dag_run.start_date else None,
            'end_date': dag_run.end_date.isoformat() if dag_run.end_date else None,
            'state': dag_run.state,
            'tables_processed': list(TABLES_CONFIG.keys()),
        }
        
        logger.info(f"DAG Run Metadata: {metadata}")
        return metadata

    # ===========================================================================
    # DAG Tasks
    # ===========================================================================

    start_task = PythonOperator(
        task_id='start_pipeline',
        python_callable=lambda: logger.info("Starting ERP to Data Lake pipeline"),
    )

    log_metadata_task = PythonOperator(
        task_id='log_run_metadata',
        python_callable=log_dag_run_metadata,
    )

    # Task Group para cada tabela (extract -> transform -> upload)
    with TaskGroup('process_tables') as process_tables:
        for table_name, config in TABLES_CONFIG.items():
            table_slug = table_name.replace('.', '_')
            
            # Get watermark
            watermark = get_watermark(table_name, config['incremental_col'])
            
            # Extract
            extract_task = PythonOperator(
                task_id=f'extract_{table_slug}',
                python_callable=extract_from_postgres,
                op_kwargs={
                    'table_name': table_name,
                    'incremental_col': config['incremental_col'],
                    'watermark': watermark,
                },
            )
            
            # Transform
            transform_task = PythonOperator(
                task_id=f'transform_{table_slug}',
                python_callable=transform_to_partitioned_parquet,
                op_kwargs={
                    'table_name': table_name,
                    'partition_col': config['partition_col'],
                },
            )
            
            # Upload
            upload_task = PythonOperator(
                task_id=f'upload_{table_slug}',
                python_callable=upload_to_minio,
                op_kwargs={
                    'table_name': table_name,
                },
            )
            
            extract_task >> transform_task >> upload_task

    cleanup_task = PythonOperator(
        task_id='cleanup_temporary_files',
        python_callable=cleanup_temporary_files,
    )

    end_task = PythonOperator(
        task_id='end_pipeline',
        python_callable=lambda: logger.info("ERP to Data Lake pipeline completed"),
    )

    # ===========================================================================
    # DAG Dependencies
    # ===========================================================================
    start_task >> log_metadata_task >> process_tables >> cleanup_task >> end_task
