from pathlib import Path
from datetime import datetime, timedelta
import random, csv

def gen_orders(out_dir: Path, start: datetime, days: int, rows_per_day: int):
    out_dir.mkdir(parents=True, exist_ok=True)

    stores = list("ABCDEF")
    sources = ["APP", "Web", "POS"]

    for d in range(days):
        day = start + timedelta(days=d)
        f = out_dir / f"orders_{day.strftime('%Y-%m-%d')}.csv"
        with open(f, "w", newline="", encoding="utf-8") as fp:
            w = csv.writer(fp)
            w.writerow(["order_id", "store_id", "user_id", "qty", "price", "ts", "dt", "source"])

            for i in range(rows_per_day):
                # 每天從 00001 開始
                oid = f"{day.strftime('%Y%m%d')}_{(i + 1):05d}"

                store_id = random.choice(stores)
                user_id = random.randint(1, 5000)

                # 08:00:00 到 17:59:59（含）的任意秒，共 10 小時
                start_seconds = 8 * 3600
                span_seconds = (18 - 8) * 3600  # 10 小時 = 36000 秒
                ts = day + timedelta(seconds=start_seconds + random.randint(0, span_seconds - 1))

                # 數量與價格可依需要調整分佈
                qty = random.randint(1, 5)
                price = random.choice([29.0, 35.0, 59.0, 79.0, 120.0])

                dt_str = ts.date().isoformat()
                src = random.choice(sources)

                w.writerow([oid, store_id, user_id, qty, price, ts.isoformat(), dt_str, src])

if __name__ == "__main__":
    start = datetime(2025, 10, 16)
    out_dir = Path(__file__).parents[1] / "data" / "raw" / "orders"
    gen_orders(out_dir, start, days=3, rows_per_day=500)
