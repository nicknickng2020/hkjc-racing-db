# HKJC 歷史賽馬數據庫（2016–2026）

免伺服器、手機及電腦直開嘅香港賽馬歷史數據庫查詢網，透過 GitHub Pages + [`sql.js`](https://github.com/sql-js/sql.js)（首次載入約 12 MB 壓縮庫並自動瀏覽器快取）直接於本機記憶體查詢完整 11 年 SQLite 數據庫。

## 線上查詢網頁

**https://nicknickng2020.github.io/hkjc-racing-db/**

- 支援手機 / 平板 / 其他電腦，毋須安裝 Python 或開啟本地伺服器
- 首次載入 ~12 MB 壓縮版並自動快取（下次秒開 0 MB 流量），每下查詢只需幾十毫秒
- 內建常用回測快捷鍵（上場谷草大熱輸左、練馬師打疊 WIN、首次戴眼罩 B1、檔位表、換潘頓等）、賽日賽果＋派彩表、以及前端 CSV 匯出

## 直接下載完整數據庫（GitHub Releases）

前往 [Releases 最新版本](https://github.com/nicknickng2020/hkjc-racing-db/releases/latest) 下載：

- `hkjc_recent_3seasons_2023_2026.csv`（約 9.8 MB，UTF-8 BOM，Excel 直開）
- `hkjc.sqlite.gz`（約 15.3 MB，壓縮版 11 年完整 SQLite）
- `hkjc.sqlite`（約 62 MB，原始 43 欄 `runners` + `dividends`）

## 數據範圍與注意事項

- 範圍：`2016-01-01` 至 `2026-12-26`（963 個賽馬日 / 9,111 場 / 113,161 筆紀錄 / 100,599 行派彩）
- **數據來源**：公開開源 repo [`sleepingarhat/tianxi-racing`](https://github.com/sleepingarhat/tianxi-racing)（不含任何個人投注紀錄）
- **重要提醒**：原始開源檔 `2016–2025` 年嘅「位置」派彩只保留咗冠軍一行，故網頁版「上名率」一律以官方規則（`field_size ≥ 8` 前三 / `4–7` 前二）計算；獨贏 `W ROI` 則為全庫完整真實派彩。

## 自動同步排程（GitHub Actions）

已啟用 `.github/workflows/sync-tianxi.yml`，每日香港時間 **`00:30` 同 `10:30`** 自動從 `sleepingarhat/tianxi-racing` 增量比對最新賽果；有新數據會自動：
- 重建 `db/hkjc_web.sqlite.gz` 並以單一最新 commit 更新 `main`（保持 repo 約 ~14 MB）＋觸發 GitHub Pages 重建
- 覆寫更新 `latest-data` GitHub Release 下載檔

亦可隨時喺 repo 嘅 **Actions → Auto-Sync HKJC Database → Run workflow** 手動觸發。

## 更新分片（電腦本機用）

喺本機重建 `hkjc.sqlite` 後，執行：

```bash
python update_db.py "C:\path\to\hkjc.sqlite"
```

再 `git commit` + `git push` 即可同步更新 GitHub Pages。
