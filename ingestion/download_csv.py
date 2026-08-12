"""
Citi Bike aylıq CSV faylını mənbədən (S3) yükləyir.

Phase 1-də real implementasiya ediləcək:
- CITIBIKE_BASE_URL + il/ay-a görə fayl adını qurmaq
- Faylı yükləyib lokal /tmp və ya raw/ qovluğuna yazmaq
- Fayl artıq mövcuddursa, yenidən yükləməmək (idempotency)
"""

import os


def download_month(year: int, month: int) -> str:
    """
    Verilən il/ay üçün Citi Bike CSV faylını yükləyir.

    Args:
        year: məsələn 2020
        month: 1-12 arası

    Returns:
        Yüklənən faylın lokal path-i.
    """
    raise NotImplementedError("Phase 1-də implementasiya ediləcək")


if __name__ == "__main__":
    base_url = os.getenv("CITIBIKE_BASE_URL")
    print(f"CITIBIKE_BASE_URL: {base_url}")
