# NYC Citi Bike Data Platform

## Bu layihə nədir?

Bu layihə NYC-nin Citi Bike (velosiped-paylaşım) sisteminin tarixi trip (səyahət) datası üzərində qurulan uçdan-uca (end-to-end) data platformasıdır. Məqsəd: hansı stansiyalarda velosiped çatışmazlığı və ya artıqlığı yarandığını göstərən analitika hazırlamaqdır.

Ətraflı plan üçün bax: [`docs/PROJECT_PLAN.md`](docs/PROJECT_PLAN.md)

## Arxitektura

```mermaid
flowchart LR
    S3["Citi Bike CSV (S3)"] --> ING["Python ingestion"]
    ING --> PG[(PostgreSQL — raw)]
    PG --> LOAD["Python load"]
    LOAD --> CH[(ClickHouse — curated)]
    CH --> DBT["dbt (staging + marts)"]
    AF["Airflow"] -.orkestrasiya edir.-> ING
    AF -.orkestrasiya edir.-> LOAD
    AF -.orkestrasiya edir.-> DBT
```

Tam diaqram və hər komponentin izahı üçün: [`docs/PROJECT_PLAN.md`](docs/PROJECT_PLAN.md), bölmə 3.

## Tech Stack

| Komponent | Texnologiya |
|---|---|
| Ingestion | Python |
| Raw storage | PostgreSQL |
| Schema migration | Liquibase |
| Transformation | dbt (ClickHouse adapteri) |
| Serving layer | ClickHouse |
| Orchestration | Apache Airflow |
| Infrastruktur | Docker Compose |

## Tələblər (Prerequisites)

- Docker və Docker Compose quraşdırılmış olmalıdır
- Git

## Quraşdırma (Setup)

1. Repo-nu klonla:
   ```bash
   git clone <bu-repo-nun-url-i>
   cd citibike-data-platform
   ```

2. `.env` faylını yarat:
   ```bash
   cp .env.example .env
   ```
   (Lokal işlətmək üçün `.env.example`-dəki default dəyərlər kifayətdir, heç nə dəyişmək məcburi deyil.)

3. Bütün servisləri ayağa qaldır:
   ```bash
   docker compose up -d
   ```

4. Servislərin sağlam (healthy) olduğunu yoxla:
   ```bash
   docker compose ps
   ```

### Alternativ: Makefile

Yuxarıdakı `docker compose ...` əmrləri əvəzinə, qısa `make` əmrlərini də işlədə bilərsən:

```bash
make          # bütün mövcud əmrlərin siyahısını göstərir
make up       # docker compose up -d
make down     # docker compose down
make restart  # dayandırıb yenidən ayağa qaldırır
make ps       # servislərin statusu
make logs     # canlı loglar
make clean    # tam təmizləmə (volume-lar da silinir)
make test     # pytest ilə testləri işlədir
```

## İstifadə

- **Airflow UI:** http://localhost:8080 (istifadəçi adı/şifrə `.env` faylında)
- **Postgres:** `localhost:5432` (DBeaver və ya `psql` ilə qoşulmaq olar)
- **ClickHouse:** `localhost:8123` (HTTP interfeysi)

## Dayandırmaq / yenidən başlatmaq

Dayandırmaq (data qalır):
```bash
docker compose down
```

Yenidən başlatmaq:
```bash
docker compose up -d
```

Tam təmizləmək (data da silinir — diqqətli ol):
```bash
docker compose down -v
```

## Layihə strukturu

```
citibike-data-platform/
├── ingestion/           # Python: CSV yükləmə və Postgres-ə yazma skriptləri
├── transformation/      # dbt layihəsi (staging + curated modellər) — Phase 2-də tam qurulacaq
├── orchestration/
│   └── dags/             # Airflow DAG faylları
├── infra/
│   ├── docker/            # əlavə Docker konfiqurasiyaları (lazım olsa)
│   └── liquibase/         # Postgres sxem migrasiya faylları (changelog)
├── tests/                # Python testləri
├── docs/
│   └── PROJECT_PLAN.md    # tam layihə planı
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

## Hazırkı status

**Phase 0 — Infrastruktur və layihə skeleti.** Bu fazada biznes məntiqi (real data yükləmə, transformasiya) yoxdur — yalnız infrastruktur (Docker Compose ilə Postgres, ClickHouse, Airflow) və layihənin qovluq strukturu hazırlanıb. Sonrakı fazalar üçün bax: `docs/PROJECT_PLAN.md`, bölmə 8 (Phase Roadmap).
