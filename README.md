# Orders Pipeline — Desafio Técnico Verity

Pipeline de dados batch orquestrado com **Apache Airflow**, processado com **PySpark** e armazenado localmente em **SQLite + Parquet**.

---

## Sumário

1. [Arquitetura da Solução](#1-arquitetura-da-solução)
2. [Estrutura do Projeto](#2-estrutura-do-projeto)
3. [Setup e Execução](#3-setup-e-execução)
4. [Decisões Técnicas](#4-decisões-técnicas)
5. [Trade-offs](#5-trade-offs)
6. [Evolução para Produção (Cloud)](#6-evolução-para-produção-cloud)
7. [Pontos Simplificados nesta Implementação Local](#7-pontos-simplificados-nesta-implementação-local)

---

## 1. Arquitetura da Solução

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          APACHE AIRFLOW  (orquestração)                     │
│                                                                             │
│  DAG: orders_pipeline  │  schedule: diário 06:00 UTC  │  catchup: True      │
│                                                                             │
│  [start]                                                                    │
│     │                                                                       │
│     ▼                                                                       │
│  [validate_source]  ── verifica SQLite source (orders_raw)                  │
│     │                                                                       │
│     ▼                                                                       │
│  [extract_window]   ── extrai business_date=D-1  ──► CSV staging            │
│     │                                                                       │
│     ▼                                                                       │
│  [process_with_spark]                                                       │
│     │   ┌─────────────────────────────────────────────────────────────┐     │
│     │   │  PySpark (local[*])                                         │     │
│     │   │  1. cast & validate types                                   │     │
│     │   │  2. deduplicate (Window ROW_NUMBER, latest ingested_at)     │     │
│     │   │  3. tag late arrivals (ingested_at > D+1)                   │     │
│     │   │  4. compute KPIs (total_orders, revenue, unique_customers…) │     │
│     │   │  5. write Parquet  ──► output/processed/{business_date}/    │     │
│     │   └─────────────────────────────────────────────────────────────┘     │
│     │                                                                       │
│     ▼                                                                       │
│  [persist_output]   ── upsert SQLite (orders_analytical) + CSV              │
│     │                                                                       │
│     ▼                                                                       │
│  [log_execution_metrics]  ── JSONL metrics (always runs)                    │
│     │                                                                       │
│     ▼                                                                       │
│  [end]                                                                      │
└─────────────────────────────────────────────────────────────────────────────┘

Origem: SQLite (orders_raw)
Saída:  SQLite (orders_analytical) + Parquet + CSV
```

---

## 2. Estrutura do Projeto

```
orders-pipeline/
├── dags/
│   └── orders_pipeline_dag.py       # DAG principal
├── src/
│   ├── extract/
│   │   └── extractor.py             # Leitura do SQLite → CSV staging
│   ├── process/
│   │   └── spark_processor.py       # PySpark: dedup, late-arrival, agregações
│   ├── load/
│   │   └── loader.py                # Persistência SQLite + CSV
│   └── utils/
│       └── metrics.py               # Observabilidade: métricas JSONL
├── config/
│   └── settings.py                  # Configurações centralizadas
├── scripts/
│   └── init_db.py                   # Seed da base source (orders_raw)
├── tests/
│   ├── test_extractor.py
│   └── test_spark_processor.py
├── data/                            # SQLite source (orders.db) — gerado pelo init_db
├── output/                          # Outputs do pipeline (Parquet, SQLite, CSVs, métricas)
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── conftest.py
└── README.md
```

---

## 3. Setup e Execução

### Pré-requisitos

- **Docker** ≥ 24 e **Docker Compose** ≥ 2.20
- **Git**

> Para execução local sem Docker, é necessário Python 3.11, Java 11+ e as dependências em `requirements.txt`.

---

### Opção A -  Docker Compose (recomendado)

> **Como funciona o boot:** O serviço `airflow-init` executa automaticamente,
> em sequência: migração do banco Airflow → criação do usuário admin →
> **seed do banco `orders_raw` com dados de exemplo** (`scripts/init_db.py`).
> Não é necessário rodar nenhum script manual antes de ativar a DAG.

```bash
# 1. Clone o repositório
git clone https://github.com/tiagopimentel/orders-pipeline.git
cd orders-pipeline

# 2. Build e suba todos os containers
docker compose up -d --build

# 3. Aguarde o airflow-init COMPLETAR (inclui seed automático do banco)
#    Você verá a mensagem: ✅  Source database seeded successfully
docker compose logs -f airflow-init
# Aguarde até ver "exited with code 0" e pressione Ctrl+C

# 4. Acesse a UI do Airflow
# http://localhost:8080  │  usuário: admin  │  senha: admin

# 5. Ative e execute a DAG
# Na UI: DAGs → orders_pipeline → clique no toggle para Enable
# O catchup processará automaticamente os últimos 7 dias
```

> ⚠️ **Atenção:** Só ative a DAG **após** o `airflow-init` terminar (passo 4).
> Se a DAG for ativada antes do init completar, o banco ainda não existe e
> a task `validate_source` falhará. Nesse caso, basta aguardar o init
> terminar e clicar em **Clear** no DagRun com falha para reexecutar.

#### Recomeçar do zero (se algo der errado no init)

```bash
# Para tudo e remove volumes (apaga o banco Airflow e os dados gerados)
docker compose down -v

# Sobe novamente do zero
docker compose up -d --build

# Acompanhe o init
docker compose logs -f airflow-init
```

#### Execução com backfill (reprocessar datas anteriores)

```bash
docker compose exec airflow-scheduler \
  airflow dags backfill orders_pipeline \
    --start-date 2026-03-14 \
    --end-date 2026-03-16

# Outra opção é abrir um terminal no docker e executar diretamente (airflow-scheduler-1)
airflow dags backfill orders_pipeline \
    --start-date 2026-03-14 \
    --end-date 2026-03-16
```

---

### Opção B — Execução local (sem Docker)

```bash
# 1. Instale dependências
pip install -r requirements.txt

# 2. Configure variáveis de ambiente mínimas para Airflow
export AIRFLOW_HOME=$(pwd)/.airflow
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///${AIRFLOW_HOME}/airflow.db"
export AIRFLOW__CORE__LOAD_EXAMPLES=false
export PYTHONPATH=$(pwd)

# 3. Inicialize o banco do Airflow
airflow db migrate
airflow users create --username admin --password admin \
  --firstname Admin --lastname User --role Admin \
  --email admin@example.com

# 4. Copie as DAGs para o diretório do Airflow
mkdir -p $AIRFLOW_HOME/dags
cp dags/* $AIRFLOW_HOME/dags/

# 5. Inicialize a base source
python scripts/init_db.py

# 6. Inicie o webserver e scheduler (terminais separados)
airflow webserver -p 8080 &
airflow scheduler &
```

---

### Opção C — Executar o script PySpark diretamente (sem Airflow)

Útil para testar o processamento isoladamente:

```bash
# A partir da raiz do projeto
PYTHONPATH=. python - <<'EOF'
from datetime import date
from src.extract.extractor import extract_temporal_window
from src.process.spark_processor import run_spark_job
from src.load.loader import persist_analytical_output

business_date = date(2026, 3, 15)

result_ext = extract_temporal_window(business_date)
print("Extracted:", result_ext)

result_spark = run_spark_job(
    input_path=result_ext["output_path"],
    business_date=str(business_date),
    execution_date="2026-03-16",
)
print("Spark:", result_spark)

result_load = persist_analytical_output(
    input_path=result_spark["output_path"],
    business_date=str(business_date),
)
print("Persisted:", result_load)
EOF
```

---

### Executar testes unitários

```bash
# Com Docker
# IMPORTANTE: os containers precisam estar rodando com os volumes atualizados.
# Se acabou de clonar ou alterar o docker-compose.yml, rode antes:
#   docker compose down && docker compose up -d --build
docker compose exec airflow-scheduler \
  bash -c "PYTHONPATH=/opt/airflow pytest /opt/airflow/tests/ -v"

# Ou diretamente no terminal do docker (airflow-scheduler-1)
bash -c "PYTHONPATH=/opt/airflow pytest /opt/airflow/tests/ -v"

# Sem Docker (a partir da raiz do projeto)
pip install pytest pytest-mock pyspark pyarrow
python -m pytest tests/ -v
```

---

### Verificar saídas

```bash
# Ver dados analíticos no SQLite (caso tenha ele instalado)
sqlite3 output/analytics.db \
  "SELECT * FROM orders_analytical ORDER BY business_date;"

# Pode verificar através do terminal do Docker
sqlite3 output/analytics.db \
  "SELECT * FROM orders_analytical ORDER BY business_date;"

# Ver Parquet gerado
python -c "
import pandas as pd, glob
files = glob.glob('output/processed/**/orders_analytical/*.parquet', recursive=True)
for f in files:
    print(pd.read_parquet(f).to_string())
"

# Ver métricas de execução
## Linux
cat output/metrics/pipeline_metrics.jsonl | python -m json.tool

## Windows
python -c "import sys, json; [print(json.dumps(json.loads(l), indent=2)) for l in open('output/metrics/pipeline_metrics.jsonl')]"
```

---

## 4. Decisões Técnicas

### 4.1 Estratégia Temporal

**Decisão**: Processar `business_date = execution_date - 1 dia`.

O pipeline roda diariamente às 06:00 UTC. A cada execução, processa todos os registros cuja `business_date` corresponde ao dia anterior (`D-1`). Isso garante que, ao processar o dia `D-1`, os registros que chegaram no próprio dia `D-1` ao longo do dia já estejam disponíveis.

Como `catchup=True`, o Airflow executa automaticamente todas as datas entre `start_date` e hoje, permitindo reprocessamento histórico sem código extra.

**Por que não processar pelo `ingested_at`?**
Processar por `ingested_at` tornaria o controle de qual "pedaço" já foi processado complexo (precisaria de watermarks persistidos). Processar por `business_date` é mais simples e alinhado ao domínio de negócio.

---

### 4.2 Tratamento de Registros Tardios (Late Arrivals)

**Decisão**: Incluir TODOS os registros para a `business_date` alvo, sem filtro de `ingested_at`.

Um registro com `business_date = 2026-03-15` mas `ingested_at = 2026-03-17` representa um pedido que ocorreu em 15/03 mas chegou ao sistema 2 dias depois. Ao reprocessar `business_date = 2026-03-15` em 17/03 (ou posterior), o `catchup` do Airflow já garante a reexecução, e nossa query captura esse registro naturalmente.

Registros tardios são **identificados e contabilizados** (`is_late_arrival = True`) para monitoramento. A janela de `lookback_days` está disponível na interface pública para futura implementação de uma camada de ingestão incremental por watermark.

---

### 4.3 Deduplicação

**Estratégia**: _Latest ingested_at wins_ por `order_id`.

```python
window_spec = Window.partitionBy("order_id").orderBy(col("ingested_at").desc())
df.withColumn("row_num", row_number().over(window_spec)).filter(col("row_num") == 1)
```

Isso resolve:
- **Retry exato**: mesmo `order_id`, mesmo payload, `event_id` diferente → mantém o mais recente
- **Atualização de status**: `order_id` passou de `pending` para `paid` → mantém o registro com status atualizado
- **Inconsistências operacionais**: múltiplas entregas do mesmo evento → mantém o mais recente

---

### 4.4 Idempotência

Todos os passos de escrita são idempotentes:

| Passo | Mecanismo |
|---|---|
| Extração (CSV staging) | Overwrite (mesma pasta por `business_date`) |
| Parquet detail | `mode("overwrite")` |
| Parquet aggregated | `mode("overwrite")` |
| SQLite analytical | `DELETE WHERE business_date = ?` + INSERT |

Reexecutar qualquer `DagRun` para a mesma data produz exatamente o mesmo resultado.

---

### 4.5 Separação entre Orquestração e Lógica

O DAG (`dags/orders_pipeline_dag.py`) **não contém lógica de negócio**. Cada task é um wrapper que importa e chama funções de `src/`. Isso permite:

- Testar os módulos de processamento sem o Airflow
- Migrar o executor sem alterar a lógica
- Reutilizar os módulos em outros contextos (CLI, notebooks, etc.)

---

### 4.6 Armazenamento Local

| Formato | Uso | Justificativa |
|---|---|---|
| SQLite (`orders.db`) | Fonte transacional | Simula um banco relacional sem infra adicional |
| CSV (staging) | Intermediário Extract→Spark | Legível por humanos, inspecionável facilmente |
| Parquet (output) | Saída processada | Columnar, comprimido, schema enforcement |
| SQLite (`analytics.db`) | Camada analítica | Consultável com SQL sem servidor |
| JSONL (métricas) | Observabilidade | Compatível com Loki, CloudWatch, etc. |

---

## 5. Trade-offs

| Decisão | Vantagem | Limitação |
|---|---|---|
| "Latest wins" por `order_id` | Simples, eficiente, sem estado | Perde histórico de transições de estado |
| Processar por `business_date` (não `ingested_at`) | Controle simples de qual janela foi processada | Requer reprocessamento ao detectar dados tardios |
| `catchup=True` + `max_active_runs=1` | Garante reprocessamento de datas; evita corridas | Backfill sequencial (mais lento para grandes ranges) |
| CSV como staging | Legível, simples | Sem schema enforcement, ineficiente em escala |
| SQLite como output analítico | Zero infra, consultável com SQL | Não escala para múltiplos escritores concorrentes |
| PySpark local (`local[*]`) | Portátil, sem cluster | Não aproveita distribuição; overhead JVM para dados pequenos |

---

## 6. Evolução para Produção (Cloud)

```
                              PRODUÇÃO (AWS)
┌──────────────────────────────────────────────────────────────────────────┐
│                                                                          │
│  Fonte: RDS / Aurora PostgreSQL (orders_raw)                             │
│      │                                                                   │
│      ▼                                                                   │
│  Ingestão: AWS Glue / Airflow KubernetesPodOperator                      │
│      │ extrai por janela temporal (business_date)                        │
│      ▼                                                                   │
│  Data Lake: S3                                                           │
│    s3://bucket/raw/business_date=YYYY-MM-DD/    ← staging Parquet        │
│      │                                                                   │
│      ▼                                                                   │
│  Processamento: AWS Glue (PySpark) ou EMR Serverless                     │
│    - Deduplicação, late-arrival, agregações                              │
│    - Saída: s3://bucket/curated/business_date=YYYY-MM-DD/                │
│      │                                                                   │
│      ▼                                                                   │
│  Camada Analítica: Redshift Serverless / Athena                          │
│    - Tabela orders_analytical (particionada por business_date)           │
│      │                                                                   │
│      ▼                                                                   │
│  Consumo: QuickSight / dbt / API                                         │
│                                                                          │
│  Orquestração: Airflow em MWAA (managed) ou EKS                          │
│  Monitoramento: CloudWatch + Airflow Alerts                              │
│  CI/CD: GitHub Actions → deploy DAGs para S3/MWAA                        │
│  Custo: Glue cobrado por DPU-hora; EMR Serverless paga por uso           │
│                                                                          │
└──────────────────────────────────────────────────────────────────────────┘
```

**Foco em custo e eficiência**:
- **EMR Serverless** ou **Glue**: zero custo quando idle, escala automaticamente
- **S3 como Data Lake**: armazenamento barato com Parquet particionado
- **Athena**: consultas pagas por TB lido — Parquet + partições reduzem custo
- **MWAA**: Airflow gerenciado sem overhead operacional

---

## 7. Pontos Simplificados nesta Implementação Local

| Aspecto | Versão Local | Versão Produção |
|---|---|---|
| Fonte de dados | SQLite | PostgreSQL / Aurora |
| Storage analítico | SQLite | Redshift / S3 + Athena |
| Staging | CSV | Parquet em S3 |
| Spark | `local[*]` em processo | EMR Serverless / Glue |
| Orquestração | Airflow (LocalExecutor) | MWAA / Airflow em K8s |
| Alertas | Logs | Email/PagerDuty/Slack |
| Segurança | N/A | IAM, KMS, VPC, SSL |
| Monitoramento | JSONL local | CloudWatch + Grafana |
| Schema enforcement | Inferido | AWS Glue Data Catalog |
| CI/CD | N/A | GitHub Actions |
