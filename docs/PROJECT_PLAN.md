# Project Plan — NYC Citi Bike Data Platform

> Bu sənəd layihənin tam planını təsvir edir: nə üçün bu layihəni qururuq, hansı texnologiyalarla, hansı ardıcıllıqla. Hər bölmənin əvvəlində qısa "Nə üçün bu bölmə var?" izahı var ki, məqsəd itməsin.

---

## 1. Problem Statement

**Nə üçün bu bölmə var?** Layihəyə başlamazdan əvvəl "kim, nə üçün, hansı qərarı vermək üçün bu data-ya baxacaq" sualına cavab vermək lazımdır. Əks halda texniki qərarlar (hansı DB, hansı sxem) əsassız olar.

Şəhər velosiped-paylaşım (bike-share) sistemlərində operatorların qarşılaşdığı əsas əməliyyat problemi **stansiya səviyyəsində tələb-təklif balanssızlığıdır**: bəzi stansiyalarda velosiped çatışmır, bəzilərində isə boş dok qalmır (velosiped qaytarmaq mümkün olmur). Bu balanssızlıq "rebalancing" adlanan prosesə ehtiyac yaradır — operator velosipedləri bir stansiyadan digərinə əl ilə daşımalıdır.

Bu layihə NYC Citi Bike-ın tarixi trip (səyahət) data-sı üzərində stansiya və gün üzrə tələb pattern-lərini üzə çıxaran bir analitik data platforması qurur.

- **Data-nın istehlakçısı (consumer):** operativ planlaşdırma/logistika komandası — rebalancing qərarları verən analitiklər.
- **Dəstəklənən qərar:** hansı stansiyalara, hansı vaxt aralıqlarında əlavə velosiped və ya boş dok tələb olunur (rebalancing prioritetləşdirməsi).

---

## 2. Data Sources

**Nə üçün bu bölmə var?** Data-nın haradan gəldiyini, nə qədər böyük olduğunu və nə qədər "təmiz" olduğunu əvvəlcədən bilmək, sonrakı bütün texniki qərarları (sxem, DQ testləri) doğru istiqamətləndirir.

| Xüsusiyyət | Dəyər |
|---|---|
| Mənbə | Citi Bike System Data (NYC) — açıq, ictimai dataset |
| URL | `https://s3.amazonaws.com/tripdata/` — autentifikasiya (API key) tələb etmir |
| Format | CSV (aylıq ZIP arxivi daxilində) |
| Həcm | Aylıq təxminən 1–2 milyon sətir (yay aylarında daha yüksək, qış aylarında aşağı) |
| Update tezliyi | Real production-da ayda bir dəfə. Bu layihədə tarixi (2020-ci il) data ilə işlədiyimiz üçün, Airflow-un backfill mexanizmi (`@monthly`, `catchup=True`) ilə "sanki vaxt keçib" simulyasiya olunur. |

**2020-ci il sxemi (istifadə etdiyimiz format):**

```
tripduration, starttime, stoptime,
start station id, start station name, start station latitude, start station longitude,
end station id, end station name, end station latitude, end station longitude,
bikeid, usertype, birth year, gender
```

**Nümunə sətir:**
```
923,"2020-01-01 00:00:56","2020-01-01 00:16:19",72,"W 52 St & 11 Ave",40.76727216,-73.99392888,505,"6 Ave & W 33 St",40.74901271,-73.98848395,39936,"Subscriber",1969,1
```

**Bilinən keyfiyyət problemləri (Known data quality issues):**

- **Sxem dəyişikliyi (schema drift):** 2021-ci ildən Citi Bike sxemi köklü şəkildə dəyişib — `ride_id`, `rideable_type`, `member_casual` sütunlarına keçib, `tripduration`, `birth year`, `gender` isə silinib. Phase 0 yalnız 2020 formatını dəstəkləyir; sonrakı fazada digər format da əlavə oluna bilər.
- `birth year` sahəsində çoxlu boş və ya qeyri-real dəyərlər var (məs. 1900-cü il kimi mənasız qiymətlər).
- `station id` bəzi fayllarda ondalıqlı formatda gəlir (məs. `72.0` — tam ədəd əvəzinə).
- Late-arriving data riski: bir ayın faylında əvvəlki/sonrakı aya aid tarixli sətirlər ola bilər (ay sərhədləri tam üst-üstə düşməyə bilər).

---

## 3. Target Architecture

**Nə üçün bu bölmə var?** Bu, layihənin "böyük şəklidir" — data hansı sistemdən hansı sistemə necə axır, hər addımda hansı alət işləyir. Diaqram bunu bir baxışda göstərir, aşağıdakı yazılı izah isə "niyə belə" sualına cavab verir.

### 3.1 Diaqram

```mermaid
flowchart LR
    subgraph Source["Mənbə"]
        S3["Citi Bike CSV<br/>(S3, aylıq fayl)"]
    end

    subgraph Ingestion["Ingestion"]
        DL["Python: download_csv"]
        LP["Python: load_to_postgres<br/>(idempotent: _source_file yoxlanışı)"]
    end

    subgraph RawZone["Raw Layer"]
        PG[(PostgreSQL<br/>raw_trips<br/>Liquibase ilə idarə olunur)]
    end

    subgraph LoadStep["Load"]
        LC["Python: load_postgres_to_clickhouse<br/>(clickhouse-connect)"]
    end

    subgraph Transform["Transformation (dbt, ClickHouse adapteri)"]
        STG["staging models<br/>(təmizləmə, tip çevrilməsi)"]
        DQ["dbt test<br/>error → fail loud<br/>warn → store_failures"]
        CUR["curated models<br/>dim_station, dim_date,<br/>fct_trips, agg_daily_station_demand"]
    end

    subgraph Serving["Serving Layer"]
        CH[(ClickHouse<br/>curated/mart)]
    end

    S3 --> DL --> LP --> PG
    PG --> LC --> STG
    STG --> DQ --> CUR --> CH

    subgraph Orchestration["Airflow (@monthly, catchup=True)"]
        direction TB
        O1["DAG hər ay üçün ayrıca run"]
    end

    Orchestration -.orkestrasiya edir.-> DL
    Orchestration -.orkestrasiya edir.-> LP
    Orchestration -.orkestrasiya edir.-> LC
    Orchestration -.orkestrasiya edir.-> STG
```

### 3.2 Komponentlərin yazılı izahı

- **Source (S3):** Citi Bike-ın açıq data anbarı. Heç bir emal olunmamış, xam CSV fayllar burada saxlanır. Biz bunu dəyişmirik, sadəcə oxuyuruq.

- **Ingestion (Python):** İki kiçik Python skripti. Birincisi (`download_csv`) faylı S3-dən yükləyir. İkincisi (`load_to_postgres`) faylı oxuyub Postgres-ə yazır. Bu addım "idempotent"dir — yəni eyni ay iki dəfə yüklənsə belə, nəticə korlanmır (əvvəlcə köhnə data silinir, sonra yenisi yazılır).

- **Raw Layer (PostgreSQL):** Xam datanın ilk "dayanacağı". Burada məlumat demək olar mənbəyə eynidir, sadəcə cədvəl şəklinə salınıb və izləmə üçün əlavə sütunlar (`_source_file`, `_ingested_at`) var. Postgres seçilib, çünki artıq praktikan var və sxem versiyalama (Liquibase) üçün rahatdır. Bu mərhələdə sürətli analitik sorğu lazım deyil — sadəcə düzgün, izlənən giriş lazımdır.

- **Load (Python + clickhouse-connect):** Postgres-də təmizlənmiş (amma hələ transformasiya olunmamış) raw data-nı ClickHouse-a köçürən körpü addımı.

- **Transformation (dbt, ClickHouse üzərində):**
  - **Staging models:** sütun adlarını standartlaşdırır, tip xətalarını (`72.0` → `72`) düzəldir, stansiya cədvəlini ayırır.
  - **dbt test:** hər modeldə keyfiyyət testləri işə düşür. Kritik testlər (məs. `not_null` açar sahələrdə) uğursuz olsa, pipeline dayanır. Qeyri-kritik testlər (məs. koordinat aralığı) uğursuz olsa, şübhəli sətirlər ayrıca saxlanır (`store_failures`), amma pipeline davam edir.
  - **Curated models:** biznes sualına cavab verən son cədvəllər (aşağıda Data Model bölməsində detallı).

- **Serving Layer (ClickHouse):** Son istifadəçinin (analitikin) sorğu yazacağı yer. ClickHouse seçilib, çünki stansiya/gün üzrə aggregasiya sorğularında (məs. "hansı stansiyada ən çox tələb var") çox sürətlidir — bu, sənin əvvəlki benchmark təcrübəndə də görünüb.

- **Orchestration (Airflow):** Bütün yuxarıdakı addımları müəyyən ardıcıllıqla, müəyyən vaxtda işə salan "dirijor". `@monthly` planlaşdırma + `catchup=True` sayəsində 2020-ci ilin hər ayı üçün ayrıca, avtomatik bir "run" yaranır — sanki vaxt real olaraq keçib.

---

## 4. Tech Stack Table

**Nə üçün bu bölmə var?** Hər texnologiya seçiminin arxasında konkret bir səbəb olmalıdır — "populyar olduğu üçün" kifayət deyil. Bu cədvəl həm sənin öz qərar prosesini sənədləşdirir, həm də layihənin müdafiəsində (defense) sənə kömək edir.

| Komponent | Seçilən texnologiya | Seçim səbəbi | Rədd edilən alternativ və səbəb |
|---|---|---|---|
| Ingestion | Python (requests/pandas) | Sadə fayl yükləmə və oxuma əməliyyatıdır, Python bunun üçün kifayətdir, əlavə framework lazım deyil | Scrapy — bu, web scraping alətidir, bizim mənbəyimiz isə birbaşa fayl download-udur, overkill olardı |
| Raw storage | PostgreSQL | Artıq təcrübəm var, relational struktur raw data üçün uyğundur, Liquibase ilə inteqrasiyası rahatdır | Data lake (yalnız fayl sistemi) — kursda bunun infrastrukturu (S3/MinIO) əhatə olunmayıb |
| Schema migration | Liquibase | Kursda keçilib, Postgres sxemini versiyalı şəkildə idarə etməyə imkan verir | Əl ilə DDL skriptləri — dəyişiklik tarixçəsi və rollback imkanı olmazdı |
| Load (Postgres→ClickHouse) | Python (clickhouse-connect) | Artıq bu kitabxana ilə praktikam var | Əlavə ETL aləti (məs. Airbyte) — kursda keçilməyib, "1 yeni alət" limitini bura sərf etmək lazım gələrdi |
| Transformation | dbt (dbt-clickhouse adapteri) | Kursda keçilib; SQL əsaslı modelləmə + built-in test funksionallığı DQ planını asanlaşdırır | İki ayrı dbt adapteri (Postgres+ClickHouse) — mürəkkəblik artırardı, birinci layihə üçün sadəlik prioritetdir |
| Serving/curated layer | ClickHouse | Aggregasiya sorğularında sürətli (öz benchmark-ımda görmüşəm), analitik iş yükü üçün nəzərdə tutulub | Snowflake — cloud xidmətdir, local/tək-əmrlə reproducibility tələbinə (Phase 0) uyğun deyil |
| Orchestration | Apache Airflow | Kursun hazırkı mövzusu, DAG-based planlaşdırma, retry/backfill mexanizmləri hazır gəlir | Cron — versiyalama, retry, monitoring, UI imkanı yoxdur |
| Infrastruktur | Docker Compose | Phase 0-ın əsas tələbi budur — tək əmrlə (`docker compose up`) bütün servislər ayağa qalxmalıdır | Kubernetes — kursda keçilsə də, tək-machine local layihə üçün həddindən artıq mürəkkəblikdir |
| Konfiqurasiya | `.env` + `.env.example` | Sadə, mərkəzləşdirilmiş, "central config" tələbinə cavab verir | — |

---

## 5. Data Model

**Nə üçün bu bölmə var?** "Data model" o deməkdir ki, hər layer-də (raw → staging → curated) data-nın formasını, açarlarını (key) və "grain"ini (bir sətir nəyi təmsil edir) əvvəlcədən dəqiq müəyyənləşdiririk. Bu olmadan transformasiya kodu xaotik olur.

### 5.1 Raw Layer (PostgreSQL) — `raw_trips`

Mənbəyə maksimum yaxın saxlanır, sadəcə izləmə üçün metadata əlavə olunur.

| Sütun | Tip | Qeyd |
|---|---|---|
| tripduration | integer | saniyə ilə |
| starttime, stoptime | timestamp | |
| start_station_id, end_station_id | text | bəzən ondalıqlı formatda gəlir, tip düzəlişi staging-də olur |
| start_station_name, end_station_name | text | |
| start_station_latitude/longitude, end_station_latitude/longitude | numeric | |
| bikeid | text | |
| usertype | text | `Subscriber` / `Customer` |
| birth_year | integer, nullable | çoxlu boş dəyər gözlənilir |
| gender | integer (0/1/2) | Citi Bike-ın öz kodlaması (0=naməlum,1,2) |
| _ingested_at | timestamp | ingestion zamanı avtomatik yazılır |
| _source_file | text | hansı fayldan gəldiyini izləmək üçün, məs. `202001-citibike-tripdata.csv` |

**Grain:** hər sətir = bir trip (bir səyahət). Rəsmi primary key mənbədə yoxdur (2020 formatında `ride_id` verilmir), ona görə composite natural key kimi (`starttime, bikeid, start_station_id`) işlədilə bilər.

### 5.2 Staging Layer (dbt, ClickHouse) — `stg_trips`, `stg_stations`

- Sütun adları standartlaşdırılır (`usertype` → `user_type`).
- `tripduration` ilə `stoptime - starttime` arasında uyğunluq yoxlanılır.
- Surrogate `trip_key` yaradılır (hash: `starttime + bikeid + start_station_id`).
- Stansiya məlumatı ayrı cədvələ çıxarılır: `stg_stations` (station_id, name, lat, lon) — start və end sütunlarından çıxarılıb unikallaşdırılır.

### 5.3 Curated / Mart Layer (dbt, ClickHouse) — Serving

| Cədvəl | Tip | Grain | Qeyd |
|---|---|---|---|
| `dim_station` | dimension | bir stansiya = bir sətir | SCD Type 1 kifayətdir (koordinatlar nadir dəyişir) |
| `dim_date` | dimension | bir tarix = bir sətir | standart tarix cədvəli (gün, ay, il, həftənin günü və s.) |
| `fct_trips` | fact | bir trip = bir sətir | `dim_station` və `dim_date`-ə FK ilə bağlanır |
| `agg_daily_station_demand` | aggregate mart | stansiya + gün = bir sətir | başlanan/bitən trip sayı, orta müddət — biznes sualına birbaşa cavab verən cədvəl |

**İncremental strategiya:** `stg_trips`, `fct_trips` və `agg_daily_station_demand` `materialized='incremental'` olaraq qurulur. Yeni ay gələndə yalnız yeni sətirlər əlavə olunur (tam yenidən qurma yoxdur). ClickHouse-da native upsert olmadığı üçün dbt-nin `delete+insert` incremental strategiyası işlədilir.

---

## 6. Pipeline Design

**Nə üçün bu bölmə var?** Bu bölmə "pipeline run olanda konkret olaraq nə baş verir" sualına cavab verir — planlaşdırma, təkrar-işə-salma (re-run), və xəta zamanı davranış.

### 6.1 Orchestration & Scheduling

- Airflow DAG-ı `schedule_interval='@monthly'`, `start_date=datetime(2020,1,1)`, `catchup=True` ilə qurulur.
- Bu, Airflow-a deyir: "2020-01-01-dən bu günə qədər hər ay üçün ayrıca run yarat" — yəni tarixi data real vaxtda gəlirmiş kimi simulyasiya olunur.
- Hər run-un öz `execution_date`-i olur (məs. `2020-01-01`), bu tarix Jinja template ilə faylın adına çevrilir (məs. `202001-citibike-tripdata.csv`).
- **Niyə bu yanaşma:** real production-da eyni DAG kodu, sadəcə `catchup=False` ilə, gələcəkdə yeni ay çıxanda avtomatik işə düşəcək — kod dəyişmir, yalnız rejim dəyişir.

### 6.2 Batch strategiyası

Tam batch (streaming deyil). Hər DAG run bir aylıq faylı tam emal edir, başdan sona.

### 6.3 Idempotency & Re-run strategiyası

Əgər eyni ay-lıq run təkrar işə düşsə (məs. əvvəlki cəhd uğursuz olub yenidən başladılıbsa):

- **Postgres tərəfində:** `load_to_postgres` addımı əvvəlcə `_source_file` üçün mövcudluq yoxlayır. Əgər həmin ay artıq varsa, köhnə sətirlər silinir, yenisi yazılır (`delete+insert`) — sadəcə "skip et" deyil, çünki əvvəlki yükləmə natamam/korrupt ola bilər.
- **ClickHouse/dbt tərəfində:** incremental modellər `unique_key` üzərində `delete+insert` strategiyası ilə işləyir — bu da təbii olaraq idempotentdir.

### 6.4 Failure Handling

| Addım | Mümkün uğursuzluq | Reaksiya |
|---|---|---|
| `download_csv` | Şəbəkə xətası, fayl tapılmır (404) | Avtomatik retry (3 dəfə, 5 dəqiqə arayla) |
| `load_to_postgres` | Sxem uyğunsuzluğu (gözlənilməz format) | Task fail olur, DAG dayanır — sxem drift-i sakitcə keçilmir, aşkar edilir |
| `load_postgres_to_clickhouse` | Bağlantı xətası | Retry (2-3 dəfə) |
| `dbt run` | SQL/model xətası | Task fail, DAG dayanır |
| `dbt test` (kritik/`error`) | Açar sahədə null, duplicate və s. | DAG fail olur, downstream addımlar işə düşmür |
| `dbt test` (qeyri-kritik/`warn`) | Aralıq/format uyğunsuzluğu | DAG davam edir, uğursuz sətirlər `store_failures` ilə ayrıca saxlanır |

**Ümumi prinsip:** "fail fast, isolate by month" — hər ay ayrı DAG run olduğu üçün, bir ayın uğursuzluğu digər ayların nəticəsinə təsir etmir.

### 6.5 Gözlənilən runtime

Dəqiq rəqəm kod yazılandan sonra ölçüləcək. Təxmini qiymətləndirmə: aylıq ~1-2M sətir üçün, ClickHouse tərəfi sürətli (əvvəlki benchmark-a əsasən saniyələr), ən çox vaxtı CSV download və Postgres insert aparacaq. Ümumi DAG run üçün təxmini **5–10 dəqiqə** gözlənilir.

---

## 7. Data Quality Plan

**Nə üçün bu bölmə var?** Data-nın "düzgünlüyünü" necə yoxlayacağımızı və səhv data aşkarlananda nə edəcəyimizi əvvəlcədən müəyyənləşdirmək lazımdır — əks halda səhv/çirkli data sakitcə serving layer-ə qədər gedib çıxa bilər.

### 7.1 Raw layer (ingestion zamanı, Python-da)

- Fayl boş deyil (0 sətir deyil).
- Gözlənilən sütun sayı/adları mövcuddur (schema drift-i erkən tutmaq üçün).
- Eyni `_source_file` təkrar yüklənmir (duplicate qarşısı alınır).

### 7.2 Staging layer (dbt testləri)

| Sahə | Test | Səviyyə |
|---|---|---|
| `starttime`, `stoptime` | `not_null` | error |
| `start_station_id`, `end_station_id` | `not_null` | error |
| `trip_key` | `unique` | error |
| `tripduration` | `> 0` (custom) | warn |
| `tripduration` vs `stoptime - starttime` | uyğunluq yoxlaması (custom) | warn |
| `usertype` | `accepted_values` (`Subscriber`, `Customer`) | warn |
| latitude/longitude | range yoxlaması (NYC üçün təxminən 40–41 / -74–-73) | warn |

### 7.3 Curated/mart layer

- `fct_trips` sətir sayı staging sətir sayı ilə uyğun olmalıdır (sətir itkisi loglanmalıdır).
- `agg_daily_station_demand`-da mənfi say dəyəri ola bilməz.
- `dim_station`-da duplicate `station_id` olmamalıdır.

### 7.4 Uğursuz test strategiyası: "Warn + Quarantine"

- **Kritik testlər** (`error` səviyyəsi, açar sahələrə aid): uğursuz olsa, `dbt test` fail olur, DAG dayanır, heç nə serving layer-ə getmir.
- **Qeyri-kritik testlər** (`warn` səviyyəsi): `config(severity='warn', store_failures=true)` ilə işarələnir. Uğursuz sətirlər dbt-nin öz audit sxemasında avtomatik saxlanır, pipeline isə davam edir.

Bu, real dünya yanaşmasıdır — tək bir kirli sətirə görə bütün ay-lıq pipeline-ı dayandırmaq praktik deyil.

---

## 8. Phase Roadmap

**Nə üçün bu bölmə var?** Layihə bir dəfəyə deyil, mərhələ-mərhələ (incremental) qurulur. Hər fazanın öz "bitmə meyarı" (Definition of Done) olmalıdır ki, "nə vaxt hazırdır" sualı subyektiv olmasın.

| Faza | Scope | Definition of Done (qısa) |
|---|---|---|
| **Phase 0** | Repo, infrastruktur skeleti, Docker Compose (Postgres, ClickHouse, Airflow), boş layihə strukturu, `.env.example`, README, bu PROJECT_PLAN.md | Fresh clone-dan `docker compose up` ilə bütün servislər healthy vəziyyətə gəlir; biznes məntiqi yoxdur |
| **Phase 1 — Ingestion + Raw layer** | Python download/load skriptləri, Liquibase ilə `raw_trips` sxemi, idempotent yükləmə | 2020-ci ilin bir neçə ayı real olaraq Postgres-ə yüklənir, təkrar run zamanı dublikat yaranmır |
| **Phase 2 — Load + Transformation** | Postgres→ClickHouse load addımı, dbt staging modelləri, DQ testləri | `dbt run` və `dbt test` uğurla işləyir, warn testlərin nəticələri görünür |
| **Phase 3 — Curated/serving layer** | `dim_station`, `dim_date`, `fct_trips`, `agg_daily_station_demand`, incremental strategiya | Curated cədvəllərdə biznes sualına real sorğu yazıla bilir |
| **Phase 4 — Orchestration** | Airflow DAG-ı (@monthly, catchup=True), bütün addımların birləşdirilməsi, failure handling | Backfill ilə bir neçə ay avtomatik run olur, bir ayın uğursuzluğu digərinə təsir etmir |
| **Phase 5 — Branching/PR workflow + polish** | Git branching strategiyası, PR review prosesi, sənədləşmənin yekunlaşdırılması, "How to run" bölməsinin real kodla uyğunlaşdırılması | Bütün repo bir stranger tərəfindən başdan-sona işə salına bilir, hər fayl izah edilə bilir |

---

## 9. Risks & Assumptions

**Nə üçün bu bölmə var?** Heç bir plan mükəmməl deyil. Bu bölmə "nə səhv gedə bilər" sualına dürüst cavab verir və gələcəkdə "niyə belə etdin" sualına hazır cavab təmin edir.

### 9.1 Risklər

| Risk | Mitigasiya / qeyd |
|---|---|
| Postgres→ClickHouse aradakı addım uğursuz olsa, iki sistem arasında tutarsızlıq yarana bilər | Addım idempotentdir (delete+insert), yenidən run edilə bilər |
| Schema drift (2020 vs 2021+ format) sakitcə səhv data ötürə bilər | `load_to_postgres` gözlənilməz formatda fail olur, sakitcə keçmir |
| Incremental strategiyada late-arriving data itə bilər | Phase 0 üçün bilinən məhdudiyyət kimi qəbul edilir |
| Warn+quarantine cədvəlləri nəzarətsiz böyüyə bilər | Gələcək fazada hesabat/alert planlaşdırıla bilər |
| Airflow `catchup=True` production-da təhlükəli ola bilər (səhv tarix aralığı çoxlu run tetikləyə bilər) | Bu, öyrənmə məqsədli qərardır; production-da `catchup=False`-a keçiriləcəyi aydın qeyd olunur |
| Local mühitdə "mənim komputerimdə işləyir" riski | Docker Compose + pinned versiyalar + `.env.example` + fresh-clone testi bunun qarşısını alır |
| İki DB (Postgres+ClickHouse) saxlamaq debugging-i çətinləşdirə bilər | Hər addımda loglama (`_source_file`, `_ingested_at`) izlənməni asanlaşdırır |

### 9.2 Fərziyyələr (Assumptions)

- Citi Bike-ın açıq data URL-i (S3 path) sabit qalacaq.
- Seçilən ay aralığında (2020-ci il) fayl formatı sabitdir.
- Local maşının resursu (RAM/disk) bir neçə aylıq data (~10–20M sətir) üçün kifayətdir.

---

## 10. How to Run

> **Qeyd:** Bu bölmə kod yazıldıqdan sonra dəqiq əmrlərlə doldurulacaq (Phase 0 tamamlanandan sonra). Aşağıda gözlənilən struktur göstərilir.

```bash
# 1. Repo-nu klonla
git clone <repo-url>
cd <repo-name>

# 2. Konfiqurasiya faylını hazırla
cp .env.example .env
# .env faylında lazımi dəyərləri doldur

# 3. Infrastrukturu ayağa qaldır
docker compose up -d

# 4. Servislərin sağlam (healthy) olduğunu yoxla
docker compose ps

# 5. (Phase 1-dən sonra) Airflow UI-ə daxil ol və DAG-ı aktivləşdir
# http://localhost:8080

# 6. İnfrastrukturu dayandırmaq üçün (data saxlanılır)
docker compose down

# 7. Tam təmizləmək üçün (data da silinir)
docker compose down -v
```

---

*Sənəd statusu: Phase 0 üçün hazırdır. Sonrakı fazalar tamamlandıqca yenilənəcək.*
