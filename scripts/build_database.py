# %% [markdown]
# Yambda database build — reorganized v7
# Generated from the project notebooks and validated audit records.
# Run from inside the Yambda_Project directory tree.


# %% [markdown]
# # Сборка базы данных Yambda — актуальная версия
#
# Ноутбук приводит `database/yambda.duckdb` к текущей физической модели: **14 физических таблиц и 4 представления**.
#
# ## Принципы безопасного запуска
#
# - Подключается к основной БД `PROJECT_ROOT/database/yambda.duckdb`.
# - Не удаляет и не перезаписывает существующие физические таблицы: используются `CREATE TABLE IF NOT EXISTS` и проверки ожидаемых размеров.
# - Сохраняет исходные события без удаления повторов; `events` не получает искусственный `event_id`.
# - Все производные таблицы строятся после базовых таблиц и представлений.
# - `item_embeddings` при необходимости загружается потоково пакетами по 10 000 строк из публичного `hf://` Parquet; если файл уже лежит локально в `data/raw/embeddings.parquet`, используется локальная копия.
# - Последние ячейки проверяют объёмы, ключи, 16 логических ссылок, материализованные таблицы и итоговый состав объектов.
#
# **Важно:** это сборочный ноутбук, а не ноутбук аудита. Подробные исследовательские проверки и интерпретации остаются в `01_eda.ipynb` и `data_quality_log`.


# %%
from pathlib import Path
import shutil
import time

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# ------------------------------------------------------------
# 1. Определяем корень проекта
# ------------------------------------------------------------
current_dir = Path.cwd().resolve()
candidates = [current_dir, *current_dir.parents]

PROJECT_ROOT = next(
    (
        path for path in candidates
        if (path / "data").is_dir() and (path / "notebooks").is_dir()
    ),
    None,
)

if PROJECT_ROOT is None:
    raise FileNotFoundError(
        "Не удалось определить корень проекта. Открой ноутбук "
        "из папки Yambda_Project или одной из её подпапок."
    )

DB_DIR = PROJECT_ROOT / "database"
DB_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DB_DIR / "yambda.duckdb"
DATA_DIR = PROJECT_ROOT / "data"


def find_source_file(filename: str, preferred_path: Path | None = None) -> Path:
    """Ищет исходный файл по ожидаемому пути, затем — внутри data/."""
    if preferred_path is not None and preferred_path.exists():
        return preferred_path

    matches = list(DATA_DIR.rglob(filename))
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        raise RuntimeError(
            f"Найдено несколько файлов {filename}: {matches}. "
            "Укажи однозначный путь к правильному источнику."
        )
    raise FileNotFoundError(f"Файл {filename} не найден внутри {DATA_DIR}.")


EVENTS_PATH = find_source_file(
    "multi_event.parquet",
    DATA_DIR / "raw" / "flat" / "50m" / "multi_event.parquet",
)
ARTIST_MAPPING_PATH = find_source_file(
    "artist_item_mapping.parquet",
    DATA_DIR / "raw" / "artist_item_mapping.parquet",
)
ALBUM_MAPPING_PATH = find_source_file(
    "album_item_mapping.parquet",
    DATA_DIR / "raw" / "album_item_mapping.parquet",
)

# Для embeddings сначала ищем локальный файл; иначе читаем публичный HF Parquet.
local_embedding_candidates = [
    DATA_DIR / "raw" / "embeddings.parquet",
    DATA_DIR / "raw" / "flat" / "50m" / "embeddings.parquet",
]
EMBEDDINGS_SOURCE = next(
    (path for path in local_embedding_candidates if path.exists()),
    "hf://datasets/yandex/yambda/embeddings.parquet",
)

print("Корень проекта:", PROJECT_ROOT)
print("Файл БД:", DB_PATH)
print("\nИсходные файлы:")
for path in [EVENTS_PATH, ARTIST_MAPPING_PATH, ALBUM_MAPPING_PATH]:
    print(f"- {path} ({path.stat().st_size / 1024**2:.1f} MB)")
print("- embeddings:", EMBEDDINGS_SOURCE)
print("\nDuckDB:", duckdb.__version__)
print("PyArrow:", pa.__version__)
print("Свободно на диске, GB:", round(shutil.disk_usage(PROJECT_ROOT).free / 1024**3, 2))


# %%
# Открываем единственное рабочее read-write подключение к основной БД.
con = duckdb.connect(str(DB_PATH), read_only=False)

# Зафиксируем UTC для воспроизводимого расчёта active_days в user_stats.
con.execute("SET TimeZone = 'UTC'")

print("Подключение:", con.execute("PRAGMA database_list").fetchdf().to_string(index=False))
print("Версия DuckDB:", duckdb.__version__)
print("Текущие объекты:")
print(
    con.execute("""
        SELECT table_name, table_type
        FROM information_schema.tables
        WHERE table_schema = 'main'
        ORDER BY table_type, table_name
    """).fetchdf().to_string(index=False)
)


# %% [markdown]
# ## 1. Базовый слой: события и справочники
#
# Создаются `events`, `users`, `items`. Таблица `events` хранит все семь исходных полей. Первичный ключ не назначается: комбинация `(uid, timestamp, item_id)` не уникальна.


# %%
# Создаём физическую таблицу событий, если её ещё нет.
con.execute("""
    CREATE TABLE IF NOT EXISTS events AS
    SELECT *
    FROM read_parquet(?)
""", [str(EVENTS_PATH)])

# Справочники пользователей и музыкальных объектов.
con.execute("""
    CREATE TABLE IF NOT EXISTS users AS
    SELECT DISTINCT uid
    FROM events
""")

con.execute("""
    CREATE TABLE IF NOT EXISTS items AS
    SELECT DISTINCT item_id
    FROM events
""")

base_counts = {
    "events": 47_790_449,
    "users": 10_000,
    "items": 934_057,
}

for table_name, expected_count in base_counts.items():
    actual_count = con.execute(
        f"SELECT COUNT(*) FROM {table_name}"
    ).fetchone()[0]
    print(f"{table_name}: {actual_count:,}")
    if actual_count != expected_count:
        raise RuntimeError(
            f"{table_name}: ожидалось {expected_count:,}, получено {actual_count:,}."
        )

print("Базовый слой создан или уже присутствует; контрольные объёмы совпали.")


# %% [markdown]
# ## 2. Таблицы связей и справочники каталога
#
# Mapping-таблицы ограничиваются объектами, присутствующими в `items`. Множественные связи одного трека с несколькими исполнителями/альбомами сохраняются.


# %%
con.execute("""
    CREATE TABLE IF NOT EXISTS artist_item_mapping AS
    SELECT
        m.artist_id,
        m.item_id
    FROM read_parquet(?) AS m
    INNER JOIN items AS i
        ON m.item_id = i.item_id
""", [str(ARTIST_MAPPING_PATH)])

con.execute("""
    CREATE TABLE IF NOT EXISTS album_item_mapping AS
    SELECT
        m.album_id,
        m.item_id
    FROM read_parquet(?) AS m
    INNER JOIN items AS i
        ON m.item_id = i.item_id
""", [str(ALBUM_MAPPING_PATH)])

con.execute("""
    CREATE TABLE IF NOT EXISTS artists AS
    SELECT DISTINCT artist_id
    FROM artist_item_mapping
""")

con.execute("""
    CREATE TABLE IF NOT EXISTS albums AS
    SELECT DISTINCT album_id
    FROM album_item_mapping
""")

mapping_expected = {
    "artist_item_mapping": 928_796,
    "album_item_mapping": 1_371_890,
    "artists": 147_626,
    "albums": 482_851,
}

for table_name, expected_count in mapping_expected.items():
    actual_count = con.execute(
        f"SELECT COUNT(*) FROM {table_name}"
    ).fetchone()[0]
    print(f"{table_name}: {actual_count:,}")
    if actual_count != expected_count:
        raise RuntimeError(
            f"{table_name}: ожидалось {expected_count:,}, получено {actual_count:,}."
        )

print("Таблицы каталога созданы или уже присутствуют; объёмы совпали.")


# %% [markdown]
# ## 3. Аналитические представления
#
# Сохраняются четыре VIEW: `v_listens`, `v_user_activity`, `v_user_source_history`, `v_user_item_listen_history`. Они являются источниками для последующей материализации физических агрегатных таблиц.


# %%
con.execute("""
    CREATE OR REPLACE VIEW v_listens AS
    SELECT
        uid,
        timestamp,
        item_id,
        is_organic,
        played_ratio_pct,
        track_length_seconds,
        played_ratio_pct > 50 AS is_listen_plus
    FROM events
    WHERE event_type = 'listen'
""")

con.execute("""
    CREATE OR REPLACE VIEW v_user_activity AS
    SELECT
        u.uid,
        COUNT(l.uid) AS listen_count,
        COUNT(DISTINCT l.item_id) AS unique_tracks,
        COUNT(*) FILTER (
            WHERE l.is_listen_plus = TRUE
        ) AS listen_plus_count,
        COUNT(*) FILTER (
            WHERE l.is_organic = 1
        ) AS organic_listens,
        COUNT(*) FILTER (
            WHERE l.is_organic = 0
        ) AS recommendation_listens
    FROM users u
    LEFT JOIN v_listens l
        ON u.uid = l.uid
    GROUP BY u.uid
""")

con.execute("""
    CREATE OR REPLACE VIEW v_user_source_history AS
    WITH user_item_sources AS (
        SELECT
            uid,
            item_id,
            BOOL_OR(is_organic = 1) AS has_organic,
            BOOL_OR(is_organic = 0) AS has_recommendation
        FROM v_listens
        GROUP BY uid, item_id
    ),
    user_source_counts AS (
        SELECT
            uid,
            COUNT(*) FILTER (
                WHERE has_organic AND NOT has_recommendation
            ) AS only_organic,
            COUNT(*) FILTER (
                WHERE has_recommendation AND NOT has_organic
            ) AS only_recommendation,
            COUNT(*) FILTER (
                WHERE has_organic AND has_recommendation
            ) AS both
        FROM user_item_sources
        GROUP BY uid
    )
    SELECT
        u.uid,
        COALESCE(s.only_organic, 0) AS only_organic,
        COALESCE(s.only_recommendation, 0) AS only_recommendation,
        COALESCE(s.both, 0) AS both,
        COALESCE(s.only_organic, 0)
            + COALESCE(s.only_recommendation, 0)
            + COALESCE(s.both, 0) AS unique_tracks
    FROM users u
    LEFT JOIN user_source_counts s
        ON u.uid = s.uid
""")

con.execute("""
    CREATE OR REPLACE VIEW v_user_item_listen_history AS
    SELECT
        uid,
        item_id,
        COUNT(*) AS listen_count,
        COUNT(*) FILTER (
            WHERE is_listen_plus = TRUE
        ) AS listen_plus_count,
        COUNT(*) FILTER (
            WHERE is_organic = 1
        ) AS organic_listens,
        COUNT(*) FILTER (
            WHERE is_organic = 0
        ) AS recommendation_listens,
        BOOL_OR(is_organic = 1) AS has_organic,
        BOOL_OR(is_organic = 0) AS has_recommendation
    FROM v_listens
    GROUP BY uid, item_id
""")

view_counts = {
    "v_listens": 46_467_212,
    "v_user_activity": 10_000,
    "v_user_source_history": 10_000,
    "v_user_item_listen_history": 13_268_889,
}

for view_name, expected_count in view_counts.items():
    actual_count = con.execute(
        f"SELECT COUNT(*) FROM {view_name}"
    ).fetchone()[0]
    print(f"{view_name}: {actual_count:,}")
    if actual_count != expected_count:
        raise RuntimeError(
            f"{view_name}: ожидалось {expected_count:,}, получено {actual_count:,}."
        )

print("Все четыре аналитических VIEW созданы и проверены по количеству строк.")


# %% [markdown]
# ## 4. Векторные признаки: `item_embeddings`
#
# Целевая схема: `item_id UINTEGER PRIMARY KEY`, `normalized_embed FLOAT[128] NOT NULL`. Загружаются только embeddings тех `item_id`, которые присутствуют в `items`. Загрузка потоковая, с возможностью продолжить неполную загрузку без повторной вставки уже имеющихся ID.


# %%
con.execute("""
    CREATE TABLE IF NOT EXISTS item_embeddings (
        item_id UINTEGER PRIMARY KEY,
        normalized_embed FLOAT[128] NOT NULL
    )
""")

EXPECTED_EMBEDDING_SOURCE_ROWS = 7_721_749
EXPECTED_ITEM_EMBEDDING_ROWS = 847_921
BATCH_SIZE = 10_000

current_embeddings = con.execute(
    "SELECT COUNT(*) FROM item_embeddings"
).fetchone()[0]

print("Строк в item_embeddings перед загрузкой:", f"{current_embeddings:,}")

if current_embeddings > EXPECTED_ITEM_EMBEDDING_ROWS:
    raise RuntimeError(
        "В item_embeddings больше строк, чем подтверждено аудитом. "
        "Остановись и проверь содержимое таблицы."
    )

if current_embeddings < EXPECTED_ITEM_EMBEDDING_ROWS:
    print("Открываем источник embeddings:", EMBEDDINGS_SOURCE)
    pf = pq.ParquetFile(str(EMBEDDINGS_SOURCE))

    source_rows = pf.metadata.num_rows
    if source_rows != EXPECTED_EMBEDDING_SOURCE_ROWS:
        raise RuntimeError(
            f"В embeddings Parquet ожидалось {EXPECTED_EMBEDDING_SOURCE_ROWS:,} строк, "
            f"получено {source_rows:,}."
        )

    start_count = current_embeddings
    total_batches = 0
    total_source_rows = 0
    started_at = time.time()

    con.execute("BEGIN TRANSACTION")
    try:
        batch_reader = pf.iter_batches(
            batch_size=BATCH_SIZE,
            columns=["item_id", "normalized_embed"],
        )

        for batch in batch_reader:
            batch_table = pa.Table.from_batches([batch])
            con.register("embedding_batch", batch_table)
            try:
                con.execute("""
                    INSERT INTO item_embeddings
                    SELECT
                        e.item_id::UINTEGER,
                        e.normalized_embed::FLOAT[128]
                    FROM embedding_batch e
                    INNER JOIN items i
                        ON e.item_id = i.item_id
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM item_embeddings stored
                        WHERE stored.item_id = e.item_id
                    )
                """)
            finally:
                con.unregister("embedding_batch")

            total_batches += 1
            total_source_rows += batch.num_rows

            if total_batches % 50 == 0:
                elapsed_min = (time.time() - started_at) / 60
                print(
                    f"Пакетов: {total_batches} | "
                    f"Прочитано: {total_source_rows:,} | "
                    f"Время: {elapsed_min:.1f} мин."
                )

        con.execute("COMMIT")

    except Exception:
        con.execute("ROLLBACK")
        raise

    final_count = con.execute(
        "SELECT COUNT(*) FROM item_embeddings"
    ).fetchone()[0]
    inserted_count = final_count - start_count

    print("\nЗагрузка embeddings завершена.")
    print("Пакетов:", total_batches)
    print("Прочитано строк источника:", f"{total_source_rows:,}")
    print("Добавлено строк:", f"{inserted_count:,}")
    print("Время, мин.:", round((time.time() - started_at) / 60, 1))
else:
    print("item_embeddings уже заполнена полностью; повторная загрузка пропущена.")

final_embeddings = con.execute(
    "SELECT COUNT(*) FROM item_embeddings"
).fetchone()[0]
if final_embeddings != EXPECTED_ITEM_EMBEDDING_ROWS:
    raise RuntimeError(
        f"Ожидалось {EXPECTED_ITEM_EMBEDDING_ROWS:,} embeddings, "
        f"получено {final_embeddings:,}."
    )

print("Итоговый размер item_embeddings:", f"{final_embeddings:,}")


# %% [markdown]
# ## 5. Пользовательские аналитические таблицы
#
# Сначала создаются таблицы первого прослушивания на уровне пользователь–трек и пользователь–исполнитель, затем общая статистика пользователя. Неоднозначные первые события не разрешаются произвольным выбором: они сохраняются через флаги.


# %%
# ------------------------------------------------------------
# 5.1. Первое прослушивание на уровне пользователь–трек
# ------------------------------------------------------------
con.execute("""
    CREATE TABLE IF NOT EXISTS user_item_first_listen AS
    WITH pair_stats AS (
        SELECT
            uid,
            item_id,
            MIN(timestamp) AS first_ts,
            COUNT(*) AS n_listens
        FROM v_listens
        GROUP BY uid, item_id
    ),
    first_event_stats AS (
        SELECT
            p.uid,
            p.item_id,
            p.first_ts,
            p.n_listens,
            COUNT(*) AS first_event_count,
            COUNT(DISTINCT l.is_organic) AS source_variants,
            COUNT(*) FILTER (
                WHERE l.is_organic IS NULL
            ) AS source_nulls,
            MIN(l.is_organic) AS source_candidate,
            COUNT(DISTINCT l.played_ratio_pct) AS ratio_variants,
            COUNT(*) FILTER (
                WHERE l.played_ratio_pct IS NULL
            ) AS ratio_nulls,
            MIN(l.played_ratio_pct) AS ratio_candidate
        FROM pair_stats p
        JOIN v_listens l
            ON p.uid = l.uid
           AND p.item_id = l.item_id
           AND p.first_ts = l.timestamp
        GROUP BY
            p.uid,
            p.item_id,
            p.first_ts,
            p.n_listens
    )
    SELECT
        uid,
        item_id,
        first_ts,
        n_listens,
        first_event_count,
        CASE
            WHEN source_variants = 1 AND source_nulls = 0
            THEN source_candidate
            ELSE NULL
        END AS first_is_organic,
        source_variants > 1 AS first_source_ambiguous,
        source_nulls > 0 AS first_source_missing,
        CASE
            WHEN ratio_variants = 1 AND ratio_nulls = 0
            THEN ratio_candidate
            ELSE NULL
        END AS first_played_ratio_pct,
        ratio_variants > 1 AS first_played_ratio_ambiguous,
        ratio_nulls > 0 AS first_played_ratio_missing
    FROM first_event_stats
""")

# ------------------------------------------------------------
# 5.2. Первое знакомство пользователя с исполнителем
# ------------------------------------------------------------
con.execute("""
    CREATE TABLE IF NOT EXISTS user_artist_first_listen AS
    WITH mapped_items AS (
        SELECT
            f.uid,
            m.artist_id,
            f.item_id,
            f.first_ts,
            f.first_is_organic,
            f.first_source_ambiguous,
            f.first_source_missing
        FROM user_item_first_listen f
        INNER JOIN artist_item_mapping m
            ON f.item_id = m.item_id
    ),
    artist_stats AS (
        SELECT
            uid,
            artist_id,
            MIN(first_ts) AS first_ts,
            COUNT(DISTINCT item_id) AS n_items
        FROM mapped_items
        GROUP BY uid, artist_id
    ),
    first_item_stats AS (
        SELECT
            a.uid,
            a.artist_id,
            a.first_ts,
            a.n_items,
            COUNT(DISTINCT m.item_id) AS first_item_count,
            COUNT(DISTINCT m.first_is_organic) AS source_variants,
            COUNT(*) FILTER (
                WHERE m.first_is_organic IS NULL
            ) AS source_nulls,
            MIN(m.first_is_organic) AS source_candidate,
            BOOL_OR(m.first_source_ambiguous) AS input_source_ambiguous,
            BOOL_OR(m.first_source_missing) AS input_source_missing
        FROM artist_stats a
        INNER JOIN mapped_items m
            ON a.uid = m.uid
           AND a.artist_id = m.artist_id
           AND a.first_ts = m.first_ts
        GROUP BY
            a.uid,
            a.artist_id,
            a.first_ts,
            a.n_items
    )
    SELECT
        uid,
        artist_id,
        first_ts,
        n_items,
        first_item_count,
        CASE
            WHEN source_variants = 1
             AND source_nulls = 0
             AND NOT input_source_ambiguous
             AND NOT input_source_missing
            THEN source_candidate
            ELSE NULL
        END AS first_is_organic,
        (
            source_variants > 1
            OR input_source_ambiguous
        ) AS first_source_ambiguous,
        (
            source_nulls > 0
            AND NOT input_source_ambiguous
            OR input_source_missing
        ) AS first_source_missing
    FROM first_item_stats
""")

# ------------------------------------------------------------
# 5.3. Общая статистика пользователя
# ------------------------------------------------------------
con.execute("""
    CREATE TABLE IF NOT EXISTS user_stats AS
    SELECT
        uid,
        MIN(timestamp) AS first_ts,
        MAX(timestamp) AS last_ts,
        ROUND(
            (MAX(timestamp)::DOUBLE - MIN(timestamp)::DOUBLE) / 86400.0,
            1
        ) AS observed_span_days,
        COUNT(DISTINCT CAST(TO_TIMESTAMP(timestamp) AS DATE)) AS active_days,
        COUNT(*) AS total_events,
        COUNT(*) FILTER (
            WHERE event_type = 'listen'
        ) AS listens,
        COUNT(*) FILTER (
            WHERE event_type = 'listen' AND is_organic = 1
        ) AS organic_listens,
        COUNT(*) FILTER (
            WHERE event_type = 'listen' AND is_organic = 0
        ) AS recommended_listens
    FROM events
    GROUP BY uid
""")

for table_name in [
    "user_item_first_listen",
    "user_artist_first_listen",
    "user_stats",
]:
    row_count = con.execute(
        f"SELECT COUNT(*) FROM {table_name}"
    ).fetchone()[0]
    print(f"{table_name}: {row_count:,}")


# %% [markdown]
# ## 6. Материализация пользовательских VIEW
#
# В исходном проекте четыре VIEW сохраняются как логический слой. Три наиболее используемых пользовательских агрегата дополнительно материализуются как физические таблицы для удобства и скорости командной аналитики.


# %%
con.execute("""
    CREATE TABLE IF NOT EXISTS user_source_history AS
    SELECT
        uid,
        only_organic,
        only_recommendation,
        "both" AS both_sources,
        unique_tracks
    FROM v_user_source_history
""")

con.execute("""
    CREATE TABLE IF NOT EXISTS user_activity AS
    SELECT *
    FROM v_user_activity
""")

con.execute("""
    CREATE TABLE IF NOT EXISTS user_item_listen_history AS
    SELECT *
    FROM v_user_item_listen_history
""")

materialized_counts = {
    "user_source_history": 10_000,
    "user_activity": 10_000,
    "user_item_listen_history": 13_268_889,
}

for table_name, expected_count in materialized_counts.items():
    actual_count = con.execute(
        f"SELECT COUNT(*) FROM {table_name}"
    ).fetchone()[0]
    print(f"{table_name}: {actual_count:,}")
    if actual_count != expected_count:
        raise RuntimeError(
            f"{table_name}: ожидалось {expected_count:,}, получено {actual_count:,}."
        )


# %% [markdown]
# ## 7. Валидация физической модели
#
# Ниже — компактная сборочная валидация. Полный аудит качества, семантики и пользовательских инвариантов остаётся в `01_eda.ipynb` и `data_quality_log`.


# %%
# ------------------------------------------------------------
# 7.1. Контрольные объёмы всех 14 физических таблиц
# ------------------------------------------------------------
EXPECTED_TABLE_COUNTS = {
    "users": 10_000,
    "items": 934_057,
    "artists": 147_626,
    "albums": 482_851,
    "events": 47_790_449,
    "artist_item_mapping": 928_796,
    "album_item_mapping": 1_371_890,
    "item_embeddings": 847_921,
    "user_activity": 10_000,
    "user_stats": 10_000,
    "user_source_history": 10_000,
    "user_item_listen_history": 13_268_889,
    "user_item_first_listen": 13_268_889,
    "user_artist_first_listen": 5_750_559,
}

row_count_results = []
for table_name, expected_count in EXPECTED_TABLE_COUNTS.items():
    actual_count = con.execute(
        f"SELECT COUNT(*) FROM {table_name}"
    ).fetchone()[0]
    row_count_results.append({
        "table_name": table_name,
        "expected_rows": expected_count,
        "actual_rows": actual_count,
        "passed": actual_count == expected_count,
    })

row_count_df = pd.DataFrame(row_count_results)
print("Проверка количества строк:")
print(row_count_df.to_string(index=False))
if not row_count_df["passed"].all():
    raise RuntimeError("Контрольные объёмы физических таблиц не совпали.")

# ------------------------------------------------------------
# 7.2. Логические ключи: NULL и повторяющиеся группы
# ------------------------------------------------------------
KEY_SPECS = {
    "users": ["uid"],
    "items": ["item_id"],
    "artists": ["artist_id"],
    "albums": ["album_id"],
    "item_embeddings": ["item_id"],
    "artist_item_mapping": ["artist_id", "item_id"],
    "album_item_mapping": ["album_id", "item_id"],
    "user_activity": ["uid"],
    "user_stats": ["uid"],
    "user_source_history": ["uid"],
    "user_item_listen_history": ["uid", "item_id"],
    "user_item_first_listen": ["uid", "item_id"],
    "user_artist_first_listen": ["uid", "artist_id"],
}

key_results = []
for table_name, key_columns in KEY_SPECS.items():
    key_expr = ", ".join(key_columns)
    null_expr = " OR ".join(f"{column} IS NULL" for column in key_columns)
    null_count = con.execute(
        f"SELECT COUNT(*) FROM {table_name} WHERE {null_expr}"
    ).fetchone()[0]
    duplicate_groups = con.execute(f"""
        SELECT COUNT(*)
        FROM (
            SELECT {key_expr}
            FROM {table_name}
            GROUP BY {key_expr}
            HAVING COUNT(*) > 1
        ) duplicates
    """).fetchone()[0]
    key_results.append({
        "table_name": table_name,
        "key": ", ".join(key_columns),
        "null_key_rows": null_count,
        "duplicate_key_groups": duplicate_groups,
        "passed": null_count == 0 and duplicate_groups == 0,
    })

key_df = pd.DataFrame(key_results)
print("\nПроверка логических ключей:")
print(key_df.to_string(index=False))
if not key_df["passed"].all():
    raise RuntimeError("Обнаружены NULL или дубликаты в логических ключах.")

# В events намеренно нет первичного ключа: (uid, timestamp, item_id) не уникален.


# %%
# ------------------------------------------------------------
# 7.3. Шестнадцать логических ссылок между таблицами
# ------------------------------------------------------------
FK_SPECS = [
    ("events.uid -> users.uid", "events", "uid", "users", "uid"),
    ("events.item_id -> items.item_id", "events", "item_id", "items", "item_id"),
    ("artist_item_mapping.item_id -> items.item_id", "artist_item_mapping", "item_id", "items", "item_id"),
    ("artist_item_mapping.artist_id -> artists.artist_id", "artist_item_mapping", "artist_id", "artists", "artist_id"),
    ("album_item_mapping.item_id -> items.item_id", "album_item_mapping", "item_id", "items", "item_id"),
    ("album_item_mapping.album_id -> albums.album_id", "album_item_mapping", "album_id", "albums", "album_id"),
    ("item_embeddings.item_id -> items.item_id", "item_embeddings", "item_id", "items", "item_id"),
    ("user_item_first_listen.uid -> users.uid", "user_item_first_listen", "uid", "users", "uid"),
    ("user_item_first_listen.item_id -> items.item_id", "user_item_first_listen", "item_id", "items", "item_id"),
    ("user_artist_first_listen.uid -> users.uid", "user_artist_first_listen", "uid", "users", "uid"),
    ("user_artist_first_listen.artist_id -> artists.artist_id", "user_artist_first_listen", "artist_id", "artists", "artist_id"),
    ("user_item_listen_history.uid -> users.uid", "user_item_listen_history", "uid", "users", "uid"),
    ("user_item_listen_history.item_id -> items.item_id", "user_item_listen_history", "item_id", "items", "item_id"),
    ("user_activity.uid -> users.uid", "user_activity", "uid", "users", "uid"),
    ("user_source_history.uid -> users.uid", "user_source_history", "uid", "users", "uid"),
    ("user_stats.uid -> users.uid", "user_stats", "uid", "users", "uid"),
]

fk_results = []
for label, child_table, child_key, parent_table, parent_key in FK_SPECS:
    null_count = con.execute(
        f"SELECT COUNT(*) FROM {child_table} WHERE {child_key} IS NULL"
    ).fetchone()[0]
    orphan_count = con.execute(f"""
        SELECT COUNT(*)
        FROM {child_table} child
        ANTI JOIN {parent_table} parent
            ON child.{child_key} = parent.{parent_key}
    """).fetchone()[0]
    fk_results.append({
        "relationship": label,
        "null_rows": null_count,
        "orphan_rows": orphan_count,
        "passed": null_count == 0 and orphan_count == 0,
    })

fk_df = pd.DataFrame(fk_results)
print("Проверка логических ссылок:")
print(fk_df.to_string(index=False))
if not fk_df["passed"].all():
    raise RuntimeError("Не пройдена одна или несколько логических FK-проверок.")

# ------------------------------------------------------------
# 7.4. Сверка физически материализованных таблиц с VIEW
# ------------------------------------------------------------
materialization_checks = {}

materialization_checks["user_activity"] = con.execute("""
    SELECT COUNT(*)
    FROM v_user_activity v
    FULL OUTER JOIN user_activity t USING (uid)
    WHERE v.uid IS NULL OR t.uid IS NULL
       OR t.listen_count IS DISTINCT FROM v.listen_count
       OR t.unique_tracks IS DISTINCT FROM v.unique_tracks
       OR t.listen_plus_count IS DISTINCT FROM v.listen_plus_count
       OR t.organic_listens IS DISTINCT FROM v.organic_listens
       OR t.recommendation_listens IS DISTINCT FROM v.recommendation_listens
""").fetchone()[0]

materialization_checks["user_source_history"] = con.execute("""
    SELECT COUNT(*)
    FROM v_user_source_history v
    FULL OUTER JOIN user_source_history t USING (uid)
    WHERE v.uid IS NULL OR t.uid IS NULL
       OR t.only_organic IS DISTINCT FROM v.only_organic
       OR t.only_recommendation IS DISTINCT FROM v.only_recommendation
       OR t.both_sources IS DISTINCT FROM v."both"
       OR t.unique_tracks IS DISTINCT FROM v.unique_tracks
""").fetchone()[0]

materialization_checks["user_item_listen_history"] = con.execute("""
    SELECT COUNT(*)
    FROM v_user_item_listen_history v
    FULL OUTER JOIN user_item_listen_history t
        ON v.uid = t.uid AND v.item_id = t.item_id
    WHERE v.uid IS NULL OR t.uid IS NULL
       OR t.listen_count IS DISTINCT FROM v.listen_count
       OR t.listen_plus_count IS DISTINCT FROM v.listen_plus_count
       OR t.organic_listens IS DISTINCT FROM v.organic_listens
       OR t.recommendation_listens IS DISTINCT FROM v.recommendation_listens
       OR t.has_organic IS DISTINCT FROM v.has_organic
       OR t.has_recommendation IS DISTINCT FROM v.has_recommendation
""").fetchone()[0]

materialization_df = pd.DataFrame([
    {"table_name": name, "mismatched_rows": count, "passed": count == 0}
    for name, count in materialization_checks.items()
])
print("\nСверка материализованных таблиц с VIEW:")
print(materialization_df.to_string(index=False))
if not materialization_df["passed"].all():
    raise RuntimeError("Материализованные таблицы не совпали с исходными VIEW.")

print("\nБазовые проверки физической модели пройдены.")


# %%
# ------------------------------------------------------------
# 7.5. Дополнительная сверка user_stats и item_embeddings
# ------------------------------------------------------------
stats_mismatches = con.execute("""
    WITH source AS (
        SELECT
            uid,
            MIN(timestamp) AS first_ts,
            MAX(timestamp) AS last_ts,
            COUNT(*) AS total_events,
            COUNT(*) FILTER (WHERE event_type = 'listen') AS listens,
            COUNT(*) FILTER (
                WHERE event_type = 'listen' AND is_organic = 1
            ) AS organic_listens,
            COUNT(*) FILTER (
                WHERE event_type = 'listen' AND is_organic = 0
            ) AS recommended_listens
        FROM events
        GROUP BY uid
    )
    SELECT COUNT(*)
    FROM user_stats u
    FULL OUTER JOIN source s USING (uid)
    WHERE s.uid IS NULL OR u.uid IS NULL
       OR u.first_ts IS DISTINCT FROM s.first_ts
       OR u.last_ts IS DISTINCT FROM s.last_ts
       OR u.total_events IS DISTINCT FROM s.total_events
       OR u.listens IS DISTINCT FROM s.listens
       OR u.organic_listens IS DISTINCT FROM s.organic_listens
       OR u.recommended_listens IS DISTINCT FROM s.recommended_listens
""").fetchone()[0]

embedding_audit = con.execute("""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT item_id) AS unique_item_ids,
        COUNT(*) FILTER (WHERE item_id IS NULL) AS null_item_ids,
        COUNT(*) FILTER (WHERE normalized_embed IS NULL) AS null_embeddings,
        COUNT(*) FILTER (
            WHERE array_length(normalized_embed) != 128
        ) AS wrong_dimensions
    FROM item_embeddings
""").fetchdf()

orphan_embeddings = con.execute("""
    SELECT COUNT(*)
    FROM item_embeddings e
    ANTI JOIN items i USING (item_id)
""").fetchone()[0]

print("Несовпадений user_stats с events:", stats_mismatches)
print("Аудит item_embeddings:")
print(embedding_audit.to_string(index=False))
print("Embeddings без соответствия в items:", orphan_embeddings)

if stats_mismatches != 0:
    raise RuntimeError("user_stats не совпадает с исходными events.")
if (
    int(embedding_audit.loc[0, "total_rows"]) != 847_921
    or int(embedding_audit.loc[0, "unique_item_ids"]) != 847_921
    or int(embedding_audit.loc[0, "null_item_ids"]) != 0
    or int(embedding_audit.loc[0, "null_embeddings"]) != 0
    or int(embedding_audit.loc[0, "wrong_dimensions"]) != 0
    or orphan_embeddings != 0
):
    raise RuntimeError("item_embeddings не прошла проверку целостности.")

print("Дополнительные проверки user_stats и item_embeddings пройдены.")


# %% [markdown]
# ## 8. Итоговая инвентаризация
#
# На выходе ожидаются 14 физических таблиц и 4 представления. `source_events` — временное VIEW над внешним Parquet — в итоговой переносимой базе не требуется и должно отсутствовать.


# %%
# Удаляем только временное VIEW source_events, если оно осталось от старой сборки.
source_events_obj = con.execute("""
    SELECT table_type
    FROM information_schema.tables
    WHERE table_schema = 'main'
      AND table_name = 'source_events'
""").fetchone()

if source_events_obj is not None:
    if source_events_obj[0] != "VIEW":
        raise RuntimeError(
            "Объект source_events существует, но это не VIEW. "
            "Автоматически удалять его небезопасно."
        )
    con.execute("DROP VIEW source_events")
    print("Временное VIEW source_events удалено.")

inventory = con.execute("""
    SELECT table_name, table_type
    FROM information_schema.tables
    WHERE table_schema = 'main'
    ORDER BY
        CASE WHEN table_type = 'BASE TABLE' THEN 1 ELSE 2 END,
        table_name
""").fetchdf()

print(inventory.to_string(index=False))
print("\nОбъекты по типам:")
print(inventory.groupby("table_type").size().to_string())

expected_physical = set(EXPECTED_TABLE_COUNTS)
expected_views = {
    "v_listens",
    "v_user_activity",
    "v_user_source_history",
    "v_user_item_listen_history",
}
actual_physical = set(
    inventory.loc[inventory["table_type"] == "BASE TABLE", "table_name"]
)
actual_views = set(
    inventory.loc[inventory["table_type"] == "VIEW", "table_name"]
)

if actual_physical != expected_physical:
    raise RuntimeError(
        f"Состав физических таблиц не совпал. "
        f"Отсутствуют: {expected_physical - actual_physical}; "
        f"лишние: {actual_physical - expected_physical}"
    )
if actual_views != expected_views:
    raise RuntimeError(
        f"Состав VIEW не совпал. "
        f"Отсутствуют: {expected_views - actual_views}; "
        f"лишние: {actual_views - expected_views}"
    )

print("\nИТОГ: 14 физических таблиц и 4 VIEW присутствуют.")
print("База готова к дальнейшей аналитической работе.")


# %% [markdown]
# ## После сборки
#
# Подключение `con` оставлено открытым для дальнейшей работы. Когда закончишь с БД, его можно закрыть отдельной ячейкой:
#
# ```python
# con.close()
# ```
#
# **Важное ограничение:** ноутбук создан по SQL, уже выполненному в `01_eda.ipynb`, и проверенным результатам журнала аудита. Он ещё не запускался в твоём локальном окружении как полный rebuild. После запуска нужно сохранить фактические результаты выполнения и, при необходимости, обновить дату/версию в `database_design_log`.

