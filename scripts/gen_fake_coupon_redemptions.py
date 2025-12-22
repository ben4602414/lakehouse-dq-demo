from __future__ import annotations
from pathlib import Path
from datetime import datetime, timedelta
import csv
import random
from typing import List, Dict, Optional

def _read_coupons(coupons_csv: Path) -> List[Dict[str, str]]:
    assert coupons_csv.exists(), f"找不到 coupons 檔案：{coupons_csv}"
    rows: List[Dict[str, str]] = []
    with open(coupons_csv, "r", encoding="utf-8", newline="") as fp:
        r = csv.DictReader(fp)
        for row in r:
            rows.append(row)
    # 強制型別轉換
    for row in rows:
        row["coupon_id"] = int(row["coupon_id"])
        row["value"] = float(row["value"])
        row["type"] = row["type"]  # amount_off / percent_off
        row["user_id"] = int(row["user_id"])
    return rows

def _read_orders_for_day(orders_dir: Path, day: datetime) -> List[Dict[str, str]]:
    f = orders_dir / f"orders_{day.strftime('%Y-%m-%d')}.csv"
    assert f.exists(), f"找不到該日的 orders 檔案：{f}"
    rows: List[Dict[str, str]] = []
    with open(f, "r", encoding="utf-8", newline="") as fp:
        r = csv.DictReader(fp)
        for row in r:
            rows.append(row)
    return rows

def _safe_int(x) -> int:
    return int(float(x))  # 允許 '3.0' 這類字串

def _safe_float(x) -> float:
    return float(x)

def _allocate_per_day(total: int, days: int) -> List[int]:
    """將 total 平均分配到 days（前面幾天分到餘數 +1），回傳每一天的配額清單。"""
    base = total // days
    rem = total % days
    return [(base + 1 if i < rem else base) for i in range(days)]

def _calc_discount(amount: float, ctype: str, cvalue: float) -> float:
    if ctype == "amount_off":
        return cvalue
    elif ctype == "percent_off":
        return amount * (cvalue / 100.0)
    else:
        raise ValueError(f"未知的優惠券類型: {ctype}")

def gen_coupon_redemptions(
    out_dir: Path,
    orders_dir: Path,
    coupons_csv: Path,
    start: datetime,
    days: int,
    total_redemptions: Optional[int] = None,
    seed: Optional[int] = 42,
    out_filename: str = "coupon_redemptions.csv",
):
    """
    產生 coupon_redemptions.csv
    欄位：redemption_id, coupon_id, order_id, user_id, redeemed_at, discount_amount

    規則：
    1. 隨機抽取 M 張優惠券（M <= 優惠券總數；若 total_redemptions=None，則隨機 1..總數）
    2. 依 M/days 平均分配到每天
    3. 每天抽 N 筆 orders，計算 amount=qty*total_amount，redeemed_at=ts
    4. 依 rows 順序配發 coupon_id（與抽出的 M 張 coupon 一一對應）
    5. 與 coupons 合併，依 type/value 計算 discount_amount
    6. 依 redeemed_at 升冪排序後，redemption_id=1..M
    """
    if seed is not None:
        random.seed(seed)

    coupons = _read_coupons(coupons_csv)
    total_coupons = len(coupons)
    assert total_coupons > 0, "coupons.csv 為空"

    # 1) 決定要兌換的總數 M（不能超過優惠券數）
    if total_redemptions is None:
        M = random.randint(1, total_coupons)
    else:
        assert 1 <= total_redemptions <= total_coupons, "total_redemptions 超出可用優惠券數量"
        M = total_redemptions

    # 隨機抽出 M 張 coupon（不重複）
    chosen_coupons = random.sample(coupons, M)
    chosen_coupon_ids = [c["coupon_id"] for c in chosen_coupons]

    # 2) 依天分配數量
    per_day = _allocate_per_day(M, days)

    # 3) 每天抽 N 筆訂單
    picked_rows: List[Dict[str, str]] = []  # 先存暫定結果（未附 coupon）
    day_ptr = start
    for d in range(days):
        day_orders = _read_orders_for_day(orders_dir, day_ptr)

        # 若某日 orders 不足 N，則只能抽該日總數（避免超抽）
        N = min(per_day[d], len(day_orders))
        if N > 0:
            # 同一天內不重複抽樣
            sampled = random.sample(day_orders, N)
            for row in sampled:
                qty = _safe_int(row["qty"])
                total_amount = _safe_float(row["total_amount"])
                amount = qty * total_amount
                picked_rows.append({
                    "order_id": row["order_id"],
                    "user_id": row["user_id"],
                    "redeemed_at": row["ts"],   # 直接使用 orders 的 ts
                    "amount": amount,           # 後續算折扣用
                    "ts_raw": row["ts"],        # 之後排序用
                })
        day_ptr = day_ptr + timedelta(days=1)

    # 若某些天的 orders 不足，總抽樣數可能 < M；則我們也只會使用相同數量的 coupons
    effective_n = min(len(picked_rows), M)
    picked_rows = picked_rows[:effective_n]
    chosen_coupons = chosen_coupons[:effective_n]
    chosen_coupon_ids = chosen_coupon_ids[:effective_n]

    # 4) 依 rows 順序配發 coupon_id（zip 對應）
    for i, row in enumerate(picked_rows):
        row["coupon_id"] = chosen_coupon_ids[i]

    # 5) 連到 coupons，計算 discount_amount
    # 建一個 coupon_id -> (type, value) 的快取
    coupon_lookup = {c["coupon_id"]: (c["type"], c["value"]) for c in chosen_coupons}

    redemptions: List[Dict[str, str]] = []
    for row in picked_rows:
        cid = row["coupon_id"]
        ctype, cvalue = coupon_lookup[cid]
        amount = float(row["amount"])
        discount = _calc_discount(amount, ctype, float(cvalue))

        redemptions.append({
            # redemption_id 之後再依時間排序給
            "coupon_id": str(cid),
            "order_id": row["order_id"],
            "user_id": str(row["user_id"]),
            "redeemed_at": row["redeemed_at"],
            "discount_amount": f"{discount:.2f}",
            "ts_raw": row["ts_raw"],  # 排序暫存
        })

    # 依 redeemed_at(ts) 升冪排序並賦予 redemption_id
    redemptions.sort(key=lambda r: r["ts_raw"])
    for i, r in enumerate(redemptions, start=1):
        r["redemption_id"] = str(i)
        del r["ts_raw"]  # 清除暫存欄位

    # 寫出結果
    out_dir.mkdir(parents=True, exist_ok=True)
    out_f = out_dir / out_filename
    with open(out_f, "w", encoding="utf-8", newline="") as fp:
        w = csv.DictWriter(fp, fieldnames=[
            "redemption_id",
            "coupon_id",
            "order_id",
            "user_id",
            "redeemed_at",
            "discount_amount",
        ])
        w.writeheader()
        for r in redemptions:
            w.writerow(r)

    print(f"✅ 已產生 {len(redemptions)} 筆 coupon_redemptions：{out_f}")

if __name__ == "__main__":
    # 專案根目錄（依你的專案結構可自行調整）
    root = Path(__file__).parents[1]
    orders_dir = root / "data" / "raw" / "orders"         # 內含 orders_YYYY-MM-DD.csv
    coupons_csv = root / "data" / "raw" / "coupons" / "coupons.csv"
    out_dir = root / "data" / "raw" / "coupon_redemptions"

    # 指定起訖日與天數（與你產 orders 時一致）
    start = datetime(2025, 10, 1)
    days = 90

    # 你可以指定固定要兌換的總數；若為 None 會在 1..總券數 內隨機
    gen_coupon_redemptions(
        out_dir=out_dir,
        orders_dir=orders_dir,
        coupons_csv=coupons_csv,
        start=start,
        days=days,
        total_redemptions=11000,  # 例如改成 500 也可以
        seed=42,
        out_filename="coupon_redemptions.csv",
    )
