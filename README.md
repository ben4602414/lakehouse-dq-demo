# Lakehouse Demo (Local, PySpark + Delta Lake)

這是一個本機最小可行環境的 Lakehouse 練習專案，適合在 Windows 上從零開始練習 PySpark 和 Delta Lake 架構。

## 專案結構
```
lakehouse_demo/
  data/
    raw/orders/          原始資料 CSV（假資料）
    bronze/              Bronze 層資料（Delta 格式）
    silver/              Silver 層資料（清洗後 Delta）
    gold/                Gold 層資料（彙總 Delta）
  checkpoints/           流式處理的 checkpoints
  notebooks/             練習用的 notebook 可放這
  scripts/
    gen_fake_orders.py   產生假資料
    verify_spark.py      驗證 PySpark 和 Delta 安裝
  src/
    spark_session.py     建立 SparkSession
    pipeline.py          之後你會在這寫 ETL 流程
  .vscode/settings.json  VS Code 的 Python 解譯器設定
  requirements.txt       依賴套件
  .gitignore
  README.md
```

## 安裝步驟
1. 安裝 JDK 17（已完成）
2. 建立虛擬環境
```powershell
cd lakehouse_demo
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```
3. 驗證 Spark 正常啟動
```powershell
python scripts\verify_spark.py
```
