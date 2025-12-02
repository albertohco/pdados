# Plataforma de Dados Integrada: PostgreSQL + Airflow + Dremio + MinIO

Projeto de infraestrutura completa para um Data Lake empresarial com ingestão incremental, virtualização de dados e orquestração de workflows.

## 🏗️ Arquitetura

```
┌─────────────────────────────────────────────────────────────┐
│                    Data Lake Platform                        │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────────┐  ┌──────────────────┐                 │
│  │   PostgreSQL     │  │   PgBouncer      │                 │
│  │   (ERP DB)       │──│  (Pool Manager)   │                 │
│  │  Transactional   │  │                  │                 │
│  └──────────────────┘  └──────────────────┘                 │
│          │                      │                             │
│          └──────────────────────┤                             │
│                                 │                             │
│                    ┌────────────▼────────────┐               │
│                    │  Apache Airflow         │               │
│                    │  - Scheduler            │               │
│                    │  - Webserver (UI)       │               │
│                    │  - LocalExecutor        │               │
│                    └─────────┬────────────┬──┘               │
│                              │            │                  │
│           ┌──────────────────┘            │                  │
│           │                               │                  │
│      ┌────▼──────┐                   ┌────▼──────┐           │
│      │   MinIO   │◄─────────────────►│  Dremio   │           │
│      │   (S3)    │   S3-compatible   │ (Virtual) │           │
│      └────┬──────┘     API            └───────────┘           │
│           │                                                    │
│      Data Lake Storage:                                       │
│      - raw/erp/*/year=YYYY/month=MM/day=DD/                  │
│      - curated/*/                                             │
│      - staging/airflow/                                       │
│      - logs/                                                  │
└─────────────────────────────────────────────────────────────┘
```

## 📋 Pré-requisitos

- **Docker** (>= 20.10)
- **Docker Compose** (>= 1.29)
- **Linux/macOS/WSL2** (zsh ou bash)
- **Espaço em disco**: mínimo 50GB recomendado
- **RAM**: mínimo 8GB, recomendado 16GB+

## 🚀 Quick Start

### 1. Clone/Prepare o repositório

```bash
cd ~/pdados
cp .env.template .env
```

### 2. Ajuste variáveis no `.env` (Importante!)

```bash
# Abra com seu editor favorito
nano .env  # ou vim, code, etc

# Altere PELO MENOS:
# - POSTGRES_PASSWORD
# - MINIO_ROOT_PASSWORD
# - MINIO_SECRET_KEY
# - AIRFLOW__CORE__FERNET_KEY (gerar novo se necessário)
```

**Gerar nova Fernet Key (Airflow):**
```bash
docker run --rm apache/airflow:2.8.0-python3.11 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 3. Crie a estrutura de diretórios local

```bash
# No host (fora do container)
mkdir -p /data/datalake/{raw/erp,curated,staging,tmp,logs,metadata/dremio}
mkdir -p ~/pdados/{dags,scripts,infra,logs}

# Permissões (se necessário ajustar usuário)
sudo chown -R 50000:0 /data/datalake
sudo chmod -R 770 /data/datalake
```

### 4. Inicie os serviços

```bash
cd ~/pdados
docker-compose up -d

# Acompanhe os logs
docker-compose logs -f

# Verifique status
docker-compose ps
```

### 5. Acesse as interfaces web

| Serviço | URL | Credenciais |
|---------|-----|-------------|
| **Airflow** | http://localhost:8080 | admin:admin (criar na 1ª execução) |
| **MinIO Console** | http://localhost:9001 | minioadmin:minioadmin_change_me... |
| **MinIO API** | http://localhost:9000 | (mesmo) |
| **Dremio** | http://localhost:9047 | dremio_admin:dremio_password... |
| **PostgreSQL** | localhost:5432 | dbuser:secure_password... |

## 📝 Configuração Pós-Deploy

### 1. Criar usuário admin do Airflow

```bash
docker-compose exec airflow-webserver airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password admin
```

### 2. Adicionar conexões do Airflow

Via UI (http://localhost:8080/admin/connection/):

**Conexão 1: PostgreSQL ERP**
- Conn ID: `erp_postgres`
- Conn Type: `Postgres`
- Host: `pgbouncer`
- Port: `6432`
- Database: `erpdb`
- Login: `dbuser`
- Password: (do `.env`)

**Conexão 2: MinIO S3**
- Conn ID: `minio_s3`
- Conn Type: `Amazon S3`
- Access Key ID: (MINIO_ACCESS_KEY)
- Secret Access Key: (MINIO_SECRET_KEY)
- Extra: 
  ```json
  {
    "host": "http://minio:9000",
    "region_name": "us-east-1",
    "s3_config_kwargs": {
      "signature_version": "s3v4"
    }
  }
  ```

### 3. Configurar Dremio para acessar MinIO

1. Acesse http://localhost:9047
2. Admin → Data Sources → New Source → Amazon S3
3. Configurar:
   - Endpoint: `http://minio:9000`
   - Access Key: (MINIO_ACCESS_KEY)
   - Secret Key: (MINIO_SECRET_KEY)
   - Bucket: `data-lake`

### 4. Ativar DAG de exemplo

O DAG `erp_to_datalake_incremental` estará disponível no Airflow UI.

**Requisitos Python adicionais** (se não automatizados):
```bash
docker-compose exec airflow-webserver pip install pandas pyarrow
```

## 📂 Estrutura de Diretórios

```
~/pdados/
├── .env                          # Variáveis de ambiente (NÃO commitar!)
├── .env.template                 # Template de referência
├── docker-compose.yml            # Orquestração de serviços
│
├── dags/
│   └── example_erp_to_datalake.py   # DAG Airflow (extract → transform → load)
│
├── scripts/
│   ├── init.sql                  # Inicialização PostgreSQL
│   ├── postgresql.conf           # Parâmetros PostgreSQL
│   ├── pgbouncer.ini             # Config PgBouncer
│   ├── userlist.txt              # Usuários PgBouncer
│   └── minio_init.sh             # Inicialização MinIO (buckets)
│
├── infra/
│   └── (reservado para IaC futura: Terraform, Ansible, etc)
│
├── logs/
│   └── (logs locais do projeto, se necessário)
│
└── README.md (este arquivo)

/data/datalake/ (no host ou volume)
├── raw/
│   └── erp/
│       ├── public/
│       │   ├── customers/
│       │   ├── orders/
│       │   └── products/
│       └── (mais schemas...)
├── curated/
│   └── (datasets refinados)
├── staging/
│   └── (dados temporários de ingestão)
├── tmp/
├── logs/
└── metadata/
    └── dremio/
```

## 🔄 Workflows Padrão

### 1. Ingestão de Dados (Airflow DAG)

**Trigger**: Daily at 2 AM (configurável no `.env` ou DAG)

**Fluxo**:
```
start
  ↓
log_run_metadata
  ↓
process_tables (paralelo para cada tabela)
  ├─ extract_from_postgres (incremental com watermark)
  ├─ transform_to_partitioned_parquet
  └─ upload_to_minio (com estrutura year/month/day)
  ↓
cleanup_temporary_files
  ↓
end
```

**Saída**: Arquivos Parquet em `s3://data-lake/raw/erp/<schema>/<table>/year=.../`

### 2. Consulta via Dremio

1. Acesse Dremio UI
2. Data Sources → data-lake (S3 configurado)
3. Browse → raw → erp → public → customers (exemplo)
4. SQL: `SELECT * FROM "data-lake"."raw"."erp"."public"."customers"`

### 3. Backup do PostgreSQL

```bash
# Backup full
docker-compose exec postgresql pg_dump -U dbuser erpdb > backup_erpdb_$(date +%Y%m%d).sql

# Restore
docker-compose exec -T postgresql psql -U dbuser erpdb < backup_erpdb_20240101.sql
```

## 🔒 Segurança

### Development (atual)
- Senhas em `.env` (NÃO commitar)
- HTTP sem TLS
- Autenticação básica

### Produção (recomendações)

1. **Secrets Management**:
   - Use Vault, AWS Secrets Manager, ou Azure Key Vault
   - Injete via orchestrator (K8s, Swarm, etc)

2. **TLS/HTTPS**:
   - Configure certificados para MinIO, Dremio, Airflow
   - Use reverse proxy (Nginx, Traefik)

3. **Network Isolation**:
   - Private subnets, VPC, security groups
   - Whitelist IPs

4. **Auditing & Logging**:
   - Centralize logs (ELK, Splunk, Datadog)
   - Enable PostgreSQL audit logging
   - MinIO object audit trail

5. **Access Control**:
   - IAM policies no MinIO
   - RBAC no Airflow
   - Row-level security (RLS) no PostgreSQL

## 📊 Monitoramento & Observabilidade

### PostgreSQL

```bash
# Conectar ao DB
docker-compose exec postgresql psql -U dbuser -d erpdb

# Ver queries ativas
SELECT pid, usename, application_name, state, query
FROM pg_stat_activity
WHERE state != 'idle';

# Tamanho de tabelas
SELECT schemaname, tablename, pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) AS size
FROM pg_tables
WHERE schemaname = 'public'
ORDER BY pg_total_relation_size(schemaname||'.'||tablename) DESC;
```

### Airflow

- **Webserver**: http://localhost:8080/admin/
- Logs de task: `/home/airflow/logs/`
- Monitoramento de DAGs, SLAs, XComs

### MinIO

- **Console**: http://localhost:9001/
- **Metrics**: `/minio/v2/metrics/cluster` (Prometheus format)

### Dremio

- **UI**: http://localhost:9047/
- Jobs, Query Performance, Data Source Health

## 🛠️ Troubleshooting

### Container não inicia
```bash
docker-compose logs <service-name>
```

### PostgreSQL recusa conexão
```bash
# Check connectivity
docker-compose exec pgbouncer psql -U dbuser -h postgresql -d erpdb -c "SELECT 1"
```

### Airflow DAG não aparece
```bash
# Refresh DAGs
docker-compose exec airflow-webserver airflow dags list

# Ver erros de parse
docker-compose exec airflow-webserver airflow dags list-import-errors
```

### MinIO bucket não acessível do Airflow
```bash
# Testar S3 connection
docker-compose exec airflow-webserver python -c "
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
s3 = S3Hook(aws_conn_id='minio_s3')
buckets = s3.list_buckets()
print(buckets)
"
```

## 📈 Performance Tuning

### PostgreSQL
- Ajustar `shared_buffers`, `effective_cache_size`, `work_mem` conforme RAM
- Executar `VACUUM ANALYZE` regularmente
- Criar índices em colunas de filtro/join
- Monitorar `pg_stat_statements`

### Airflow
- Aumentar `parallelism` e `dag_concurrency` se CPU/RAM permitir
- Usar `LocalExecutor` (atual) para dev; `CeleryExecutor` para prod
- Otimizar DAGs: evitar loops pesados em Python, usar operadores do DB

### MinIO
- Usar SSD para `/minio_data`
- Configurar ciclos de compactação
- Lifecycle rules para dados antigos

### Dremio
- Incrementar `DREMIO_JAVA_SERVER_EXTRA_OPTS` (heap memory) conforme workload
- Usar reflections para datasets consultados frequentemente
- Materialize curated datasets em Parquet

## 📚 Referências

- [PostgreSQL Docs](https://www.postgresql.org/docs/)
- [Apache Airflow Docs](https://airflow.apache.org/docs/)
- [MinIO Docs](https://min.io/docs/)
- [Dremio Docs](https://docs.dremio.com/)
- [Docker Compose Docs](https://docs.docker.com/compose/)

## 🤝 Contribuindo

Para contribuir com melhorias, fixes ou documentação:

1. Crie uma branch: `git checkout -b feature/sua-feature`
2. Commit mudanças: `git commit -m "Add feature"`
3. Push: `git push origin feature/sua-feature`
4. Abra um Pull Request

## 📄 Licença

Projeto de exemplo — sinta-se livre para adaptar e utilizar.

