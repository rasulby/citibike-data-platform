"""
Yüklənmiş CSV faylını Postgres-in raw_trips cədvəlinə yazır.

Phase 1-də real implementasiya ediləcək:
- CSV-ni oxumaq (pandas)
- _source_file üçün mövcudluq yoxlaması (idempotency: delete+insert)
- Postgres-ə yazmaq
"""


def load_file(local_csv_path: str, source_file_name: str) -> int:
    """
    CSV faylını raw_trips cədvəlinə yükləyir.

    Args:
        local_csv_path: lokal CSV faylının yolu
        source_file_name: mənbə faylın adı (_source_file sütunu üçün)

    Returns:
        Yüklənən sətir sayı.
    """
    raise NotImplementedError("Phase 1-də implementasiya ediləcək")
