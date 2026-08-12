"""
ingestion/ modulları üçün testlər.

Phase 1-də real testlər əlavə olunacaq:
- download_month() düzgün fayl adı qururmu
- load_file() idempotentdirmi (eyni _source_file iki dəfə yüklənəndə dublikat yaranmır)
"""

import ingestion.download_csv as download_csv
import ingestion.load_to_postgres as load_to_postgres


def test_sanity_check():
    """Phase 0 üçün: modullar düzgün import olunur, testin özü işləyir."""
    assert True


def test_download_month_not_implemented_yet():
    """Phase 1-ə qədər gözlənilən davranış: funksiya hələ NotImplementedError verir."""
    try:
        download_csv.download_month(2020, 1)
        assert False, "Phase 0-da bu funksiya hələ implementasiya olunmamalıdır"
    except NotImplementedError:
        pass


def test_load_file_not_implemented_yet():
    """Phase 0 üçün: load_file hələ implementasiya olunmayıb."""
    try:
        load_to_postgres.load_file("dummy.csv", "dummy_source.csv")
        assert False, "Phase 0-da bu funksiya hələ implementasiya olunmamalıdır"
    except NotImplementedError:
        pass
