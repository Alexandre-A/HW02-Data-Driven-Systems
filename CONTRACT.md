# CONTRATO PARTILHADO

> Igual para as duas pessoas. Não alterar sem acordo das duas.

## Stack
- **Armazenamento:** RustFS (compatível com S3), bucket `lake`. Credenciais: `zone_public` (só leitura dos dados públicos), `svc_platform` (a plataforma, acesso total), `svc_maintenance` (apagar) e **uma por tenant, criada pelo comando de onboarding** (nunca no `.env` nem no repositório).
- **Motor SQL:** DuckDB (Python), extensões `httpfs`, `delta`, `excel`, `avro`, `postgres`.
- **Escrita Delta:** `deltalake` (delta-rs) em Python.
- **Metadados operacionais:** Postgres, schema `ops`. O mesmo Postgres tem o CRM federado, no schema `crm`.
- **App:** Streamlit (da Pessoa 2).
- Tenants e utilizadores vivem no Postgres (`ops.tenants`, `ops.users`) e criam-se pela CLI. Seed de demo: tenants `nike` e `adidas`; utilizadores `nike_analyst`, `nike_junior`, `adidas_analyst`, `adidas_junior`, `admin`.
- **Utilizadores (pessoas) não têm credenciais no RustFS:** partilham a do seu tenant. O `role` (`analyst` | `junior` | `admin`) decide as máscaras de colunas, aplicadas na camada de acesso.

## Ambiente Python (uv)
- O projeto Python é gerido com **uv**: um único `pyproject.toml` na raiz, `uv.lock` versionado e `.python-version` com `3.12`.
- Instalar: `uv sync`. Correr qualquer comando: `uv run …` (por exemplo `uv run python -m datagen.stream`, `uv run pytest`, `uv run streamlit run app/main.py`). Ninguém usa `pip install` nem um venv criado à mão.
- Acrescentar dependências: `uv add <pacote>` (de desenvolvimento: `uv add --dev <pacote>`), **no PR que precisa delas**.
- Conflito no `uv.lock` num merge: fica com a versão de `main` do `uv.lock`, junta à mão só as linhas do `pyproject.toml` e corre `uv lock`. Nunca se edita o `uv.lock` à mão.
- O `pyproject.toml` é partilhado: cada pessoa só acrescenta as dependências de que precisa; mudar versões já existentes, ou a versão do Python, precisa de acordo.
- Os serviços (RustFS, Postgres) correm em Docker; o código Python corre no host com `uv run`, ligado a eles pelas portas do `docker-compose.yml`.

## Pastas e donos
```
docker-compose.yml, .env.example            → P1  (inclui criar o pyproject inicial com uv init)
datagen/                                    → P1  (gerador de dados sintéticos)
lakehouse/storage.py                        → P1  (acesso ao RustFS/local, caminhos)
lakehouse/arrival/                          → P1  (watcher, registo, extração, drift)
lakehouse/bronze.py                         → P1  (vistas bronze)
lakehouse/middleware/                       → P1  (monitor, política, conversão, compactação)
bench/                                      → P1
ops/schema.sql                              → P1  (tabelas ops.*)
lakehouse/silver.py, lakehouse/gold.py      → P2
lakehouse/access.py                         → P2  (ligação DuckDB por tenant)
lakehouse/offboard.py                       → P2
app/, tests/isolation/, postgres/crm.sql    → P2
lakehouse/tenants.py                        → P1  (ciclo de vida de tenants e utilizadores)
lakehouse/cli.py                            → partilhado: cada pessoa acrescenta os seus subcomandos
lakehouse/config.py, CONTRACT.md,
pyproject.toml, uv.lock, .python-version    → partilhados (ver "Ambiente Python")
```

## Caminhos no bucket `lake`
```
raw/public/<source>/arrival_date=YYYY-MM-DD/<ficheiro original>
raw/private/tenant_id=<tenant>/<source>/arrival_date=YYYY-MM-DD/<ficheiro original>
   + para .xlsx/.pdf/.xml: <ficheiro original>.jsonl ao lado (extração à chegada)
raw/_quarantine/<mesmo caminho relativo>       (ficheiros com drift incompatível)
raw_archive/<mesmo caminho relativo>           (raw já convertido, após o período de graça)
optimized/public/<source>/                     (Delta, partição arrival_date)
optimized/private/tenant_id=<tenant>/<source>/ (Delta, partição arrival_date)
gold_mat/<zone>/<tabela>/                      (gold materializada, da P2)
```
Zona = `public` | `nike` | `adidas`. **Nunca** um ficheiro com dados de dois tenants.

## Fontes
| source | zona | formato que chega | lido pelo DuckDB como |
|---|---|---|---|
| `news` | public | JSON lines | `read_json` |
| `rss` | public | XML | `.jsonl` extraído |
| `pageviews` | public | CSV | `read_csv` |
| `archive` | public | Parquet e Avro | `read_parquet` / `read_avro` |
| `kpis` | nike, adidas | Excel (.xlsx) | `.jsonl` extraído (ou `read_xlsx`) |
| `contracts` | nike, adidas | PDF | `.jsonl` extraído (1 linha por PDF, campo `text`) |
| CRM | federado | Postgres `crm.campaign_budget(tenant_id, …)` | extensão `postgres` |

## Colunas que a vista bronze expõe sempre
Colunas da fonte com os **nomes canónicos** (renomeações já aplicadas), mais:
`_source_file`, `arrival_date`, `tenant_id` (NULL se público), `visibility` (`public`|`private`), `_storage` (`raw`|`optimized`).

## Interfaces entre as duas pessoas
```python
# P1 entrega (lakehouse/bronze.py):
def register_bronze_views(con: duckdb.DuckDBPyConnection, zones: list[str]) -> None:
    """Cria em `con` as vistas bronze_<source> para as zonas dadas
    (optimized ∪ raw ainda não convertido, renomeações aplicadas)."""

# P1 entrega (lakehouse/arrival/drift.py):
def check_schema(file_path: str, zone: str, source: str) -> DriftResult
# DriftResult: status "pass"|"evolve"|"quarantine"|"needs_confirmation",
#              renames: dict[novo -> canónico], changes: list[dict], reason: str

# P1 entrega (lakehouse/tenants.py):
def authenticate(username: str, password: str) -> dict | None   # {username, tenant_id, role}
def get_tenant_credentials(tenant: str) -> tuple[str, str]      # (access_key, secret_key)

# P2 entrega (lakehouse/access.py): uma linha em ops.query_log por cada query executada.
```

## Tabelas `ops` no Postgres (P1 cria; a P2 escreve só em `query_log`)
```sql
ops.file_registry(path PK, zone, source, arrival_date, size_bytes, sha256,
                  format, status, registered_at)        -- status: registered|quarantined|converted|archived
ops.source_schemas(zone, source, column_name, data_type, PRIMARY KEY(zone, source, column_name))
ops.column_mappings(zone, source, from_name, to_name, confidence, decided_by, decided_at)
ops.drift_events(id, path, zone, source, kind, detail jsonb, status, created_at, resolved_by)
ops.converted_partitions(zone, source, arrival_date, delta_version, converted_at,
                         PRIMARY KEY(zone, source, arrival_date))
ops.conversion_log(id, zone, source, arrival_date, action, files_in, bytes_in,
                   files_out, bytes_out, duration_ms, reason, created_at)  -- action: convert|compact
ops.query_log(id, ts, username, tenant, sql, sources text[], duration_ms, rows, ok)
ops.tenants(tenant_id PK, display_name, status, -- active | offboarding | removed
            storage_access_key, storage_secret_enc, created_at, removed_at)
ops.users(username PK, password_hash, tenant_id NULL REFERENCES ops.tenants,
          role, created_at, disabled_at)   -- admin tem tenant_id NULL
```

## CLI `lake`
Um único comando, `uv run lake …` (Typer, declarado em `[project.scripts]` do `pyproject.toml`). Cada pessoa acrescenta os seus subcomandos em módulos próprios; `lakehouse/cli.py` só os junta.

```
# P1
lake up                         # cria bucket, política e credenciais de serviço; aplica ops/schema.sql
lake seed-demo                  # tenants nike/adidas + 5 utilizadores + dados sintéticos
lake tenants add|list <tenant>  ·  lake users add|disable <username> [--tenant] [--role]
lake datagen [--scale N]  ·  lake stream --source news --rate 5/s
lake watch                      # watcher de chegada (loop)
lake drift list|confirm <id>|reject <id>
lake middleware run [--once] [--dry-run]   ·  lake middleware status
lake convert <zone> <source> <date>  ·  lake compact <zone> <source> <date>   # manuais, para a demo
lake bench <nome>
# P2
lake query --user <username> "SELECT …"     # corre SQL com o isolamento desse utilizador
lake tenants remove <tenant>                 # offboarding com verificação
lake leaktest                                # testes de fuga
lake app                                     # arranca o Streamlit
```
