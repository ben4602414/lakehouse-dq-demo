from pathlib import Path
import random
import csv

def gen_coupons(out_dir: Path, total_coupons: int = 20000, seed: int | None = 42):
    """
    產生 coupons.csv，欄位：coupon_id, value, type, user_id
    - coupon_id: 1 ~ total_coupons（預設 20000）
    - type: 優惠券類型（amount_off, percent_off）
    - value: amount_off 對應 [50, 100]; percent_off 對應 [10, 20]
    - user_id: 隨機從 1~5000 中挑選
    """
    if seed is not None:
        random.seed(seed)

    out_dir.mkdir(parents=True, exist_ok=True)
    f = out_dir / "coupons.csv"

    types = ["amount_off", "percent_off"]
    amount_values = [50, 100]
    percent_values = [10, 20]

    with open(f, "w", newline="", encoding="utf-8") as fp:
        w = csv.writer(fp)
        w.writerow(["coupon_id", "value", "type", "user_id"])

        for cid in range(1, total_coupons + 1):
            ctype = random.choice(types)
            if ctype == "amount_off":
                value = random.choice(amount_values)
            else:
                value = random.choice(percent_values)
            user_id = random.randint(1, 5000)
            w.writerow([cid, value, ctype, user_id])

    print(f"✅ 已產生 {total_coupons} 筆優惠券：{f}")

if __name__ == "__main__":
    # 專案根目錄/data/raw/coupons
    out_dir = Path(__file__).parents[1] / "data" / "raw" / "coupons"
    gen_coupons(out_dir, total_coupons=20000, seed=42)
