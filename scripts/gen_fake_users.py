from pathlib import Path
import random
import csv

def gen_users(out_dir: Path, total_users: int = 5000, seed: int | None = 42):
    """
    產生 users.csv，欄位：user_id, city, channel, gender
    - user_id: 1 ~ total_users（預設 5000）
    - city: A~F 六個城市
    - channel: Online 或 Store
    - gender: F 或 M
    """
    if seed is not None:
        random.seed(seed)

    out_dir.mkdir(parents=True, exist_ok=True)
    f = out_dir / "users.csv"

    cities = list("ABCDEF")             # A, B, C, D, E, F
    channels = ["Online", "Store"]      # 線上或實體註冊
    genders = ["F", "M"]                # 女 / 男

    with open(f, "w", newline="", encoding="utf-8") as fp:
        w = csv.writer(fp)
        w.writerow(["user_id", "city_id", "channel_id", "gender_id"])

        for uid in range(1, total_users + 1):
            city = random.choice(cities)
            channel = random.choice(channels)
            gender = random.choice(genders)
            w.writerow([uid, city, channel, gender])

    print(f"✅ 已產生 {total_users} 筆使用者：{f}")

if __name__ == "__main__":
    # 專案根目錄/data/raw/users
    out_dir = Path(__file__).parents[1] / "data" / "raw" / "users"
    gen_users(out_dir, total_users=5000, seed=42)
