# RFM 與資料品質（Data Quality）監控儀表板

## 專案概覽（Overview）

本專案是一個 **Lakehouse 架構的分析型資料管線（Analytics Pipeline）**，主要用來展示以下能力：

- 端到端 **Bronze → Silver → Gold** 的資料分層設計
- 一套 **系統化、可監控的資料品質（Data Quality, DQ）框架**
- 用於顧客行為分析的 **RFM 模型**
- 為 BI 儀表板設計的 **分析即用（BI-ready）資料結構**

🎯 **專案目的**  
此 Repository 為 **面試導向的示範專案**，著重於：

- 資料模型設計的清晰度  
- 資料品質治理（DQ）思維  
- 分析邏輯與資料工程決策能力  

而非以 UI 或視覺效果為主。

---

## 架構與資料流程（Architecture & Data Flow）
```text
原始資料 / 模擬資料
↓
Bronze 層（Schema 與基本型別驗證，不修改資料）
↓
Silver 層（資料清洗、商業規則驗證、關聯一致性檢查）
↓
Gold 層（商業指標彙總 / RFM）
↓
BI 匯出（DuckDB / Parquet）
↓
Power BI 儀表板
```


**核心設計原則：**

- 以資料分層方式 **隔離資料品質問題**
- 每次 pipeline 皆具備 **run 等級的可追蹤性**
- BI 僅存取 **已清洗、可直接分析的資料**

---

## 資料品質設計（Data Quality Design）

在此專案中，**資料品質本身即是資料（Data as Data）**，而非僅存在於 log 中。

### DQ 組件說明

| 組件 | 說明 |
|----|----|
| `dq_metrics` | 結構化的驗證結果（通過 / 失敗 / 指標） |
| `quarantine` | Row-level 錯誤資料，用於問題追蹤 |
| `logs/` | 各層 Pipeline 執行與除錯紀錄 |
| `conf/rules/` | 宣告式（Declarative）的 DQ 規則 |
| `conf/schemas/` | Schema 與欄位約束定義 |

### DQ 設計亮點

- 規則驅動的資料驗證：
  - Schema
  - Null 檢查
  - 數值範圍
  - Enum
  - Foreign Key 關聯
- **關注點分離（Separation of Concerns）**
  - Metrics：用於監控
  - Quarantine：用於調查與除錯
- 為 **Power BI Drill-through** 設計：
  - KPI → Table → Layer → Bad Records

---

## RFM 模型設計（RFM Model Design）

Gold 層包含一張 **RFM Fact Table**，用於顧客行為分析：

| 指標 | 說明 |
|----|----|
| Recency | 距離最近一次消費的天數 |
| Frequency | 消費次數 |
| Monetary | 消費總金額 |

**設計考量：**

- RFM 計算粒度為 **user × store**
- 可支援以下分析：
  - 門市顧客結構分析
  - Coupon 成效分析
- 將計算邏輯前移至資料層，避免 BI 重算

---

## BI 與儀表板使用情境（BI & Dashboard Use Cases）

Power BI 儀表板主要回答兩個問題：

### 1️⃣ 資料現在健康嗎？
- 最新失敗的資料表數量
- 異常資料筆數（Bad Records）
- 受影響的層級（Silver / Gold）
- Drill-through 至 Quarantine 明細

### 2️⃣ 商業數據長什麼樣？
- 營收趨勢
- RFM 分群
- 活躍會員數
- Coupon 使用率與成效

> BI 僅負責呈現，**所有核心邏輯皆落在資料層**

---

## 專案結構（Project Structure）

```text
/
├── src/                # 核心 Pipeline 與 DQ 邏輯
├── conf/               # Schema、規則、欄位對應設定
├── data/               # Bronze / Silver / Gold 輸出資料
├── bi/duckdb/          # BI 匯出與中繼層
├── logs/               # 各層各表執行紀錄
├── scripts/            # 模擬資料產生器
├── notebooks/          # 查詢範例與資料探索
├── requirements.txt
└── README.md
```

## 安裝步驟
1. 安裝 JDK 17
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
