from pathlib import Path
from datetime import datetime, timedelta
import random, csv

def gen_orders(out_dir: Path, start: datetime, days: int, rows_per_day: int):
    out_dir.mkdir(parents=True, exist_ok=True)

    # 預設的優惠券代碼池
    coupons = ["SAVE10", "FREESHIP", "DISCOUNT20", "WELCOME5", None]

    for d in range(days):
        day = start + timedelta(days=d)
        f = out_dir / f"orders_{day.strftime('%Y-%m-%d')}.csv"
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["order_id","user_id","ts","item_id","category","qty","price","city","source","coupon_code"])
            for i in range(rows_per_day):
                oid = f"{day.strftime('%Y%m%d')}-{i:05d}"
                uid = random.randint(1, 200)
                ts  = day + timedelta(seconds=random.randint(0, 86400-1))
                item = random.randint(100, 150)
                cat  = random.choice(["snack","drink","daily","fresh"])
                qty  = random.randint(1, 5)
                price= random.choice([29.0, 35.0, 59.0, 79.0, 120.0])
                city = random.choice(["Taipei","Taichung","Tainan","Kaohsiung"])
                src  = random.choice(["app","web","store"])
                coupon = random.choice(coupons)
                w.writerow([oid, uid, ts.isoformat(), item, cat, qty, price, city, src, coupon])

if __name__ == "__main__":
    start = datetime(2025, 7, 7)
    gen_orders(Path(__file__).parents[1] / "data" / "raw" / "orders", start, 3, 500)
