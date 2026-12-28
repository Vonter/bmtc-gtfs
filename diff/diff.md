# GTFS changes

Generated: 2026-12-28T04:53:58+00:00

**Comparison:** `a4702664d65b:gtfs/bmtc.zip` → `gtfs/bmtc.zip`.
**Feed version:** 20261109 → 20261228. **Validity:** 2026-11-09–2027-11-09 → 2026-12-28–2027-12-28.

## File changes

| File | Before | After | Net | Added | Deleted | Modified |
|---|---:|---:|---:|---:|---:|---:|
| `agency.txt` (unchanged) | 1 | 1 | 0 | 0 | 0 | 0 |
| `attributions.txt` (unchanged) | 2 | 2 | 0 | 0 | 0 | 0 |
| `calendar.txt` | 61 | 36 | -25 | 6 | 31 | 30 |
| `fare_attributes.txt` | 159 | 123 | -36 | 0 | 36 | 0 |
| `fare_rules.txt` | 4,076,274 | 3,519,733 | -556,541 | 25,393 | 581,934 | 0 |
| `feed_info.txt` | 1 | 1 | 0 | 0 | 0 | 1 |
| `routes.txt` | 5,063 | 5,005 | -58 | 76 | 134 | 272 |
| `shapes.txt` | 4,237,296 | 4,247,587 | +10,291 | 437,912 | 427,621 | 4,970 |
| `stop_times.txt` | 2,238,693 | 2,126,568 | -112,125 | 2,081,898 | 2,194,023 | 562 |
| `stops.txt` | 10,128 | 10,171 | +43 | 75 | 32 | 9,962 |
| `translations.txt` | 9,910 | 9,953 | +43 | 75 | 32 | 0 |
| `trips.txt` | 69,642 | 67,343 | -2,299 | 65,499 | 67,798 | 129 |

**Total:** 5,898,501 row/column/file changes; 0 files added, 0 deleted, 10 modified, 0 not compared.

**Trip-ID caveat:** 73/1,844 shared trip IDs now refer to a different route/direction. Trip and stop-time modifications are literal ID-based changes, not counts of changed or cancelled services. Shape-point changes also include geometry resampling and sequence shifts.

## Route service changes

- **Added route names (74):** 210-TP DKMS-PPLO, 215-C D34G-RVMS-KMT, 215-C JSD-RVMS-KMT, 217-E KMT-MTA, 223-H KGR-JBMS-DNH, 227-D KMT-BLL, 227-S KBS-MCB, 231-E KBS-DLP, 231-E KMT-DLP, 240-N MRTG-TBKR-HHC, 242-ZA KMT-CFLS, 244-C SBS-VSD-NBV11; +62 more.
- **Removed route names (87):** 13 MDP-BSK, 2, 210-CA KMT-GBL, 210-N PPLO-SNBS, 211-U ANJP-JLOT, 215-Z SBS-KMP, 226-M BDD-MRBS, 227-T BEML5-RRG-CKT, 234-A UST-MRBS, 240-HA, 240-MT, 242-ZC KMT-CFLS; +75 more.
- **ID reassignment:** 44 retained route names have different route IDs.

Largest changes in scheduled trip records, grouped by route name; directions and duplicate names combined. Renames are not inferred.

| Route | Before | After | Net |
|---|---:|---:|---:|
| EXP-SAMPARKA-1 | 0 | 240 | +240 |
| SAMPARKA-1 | 0 | 240 | +240 |
| 502-H | 357 | 188 | -169 |
| MF-18J | 0 | 126 | +126 |
| SPL 213-B | 0 | 80 | +80 |
| 129 | 157 | 81 | -76 |
| MF-18JP | 0 | 72 | +72 |
| MF-22HS | 0 | 64 | +64 |

## Notable field changes

- **stops.txt:** stop_desc 9,896; stop_lon 134; stop_lat 132; stop_name 66 modified rows.
- **routes.txt:** route_desc 266; route_long_name 12 modified rows.

## Reproduce and interpret

```sh
python3 diff/diff.py --base-ref a470266
```

[GTFS Diff 2.0.0-rc1](https://github.com/MobilityData/gtfs-diff/blob/main/spec/v2/specification.md) JSON: `diff.json`. Full counts; at most 50 row examples per file across all actions. Rows match declared keys; keyless relations use complete rows. CSV row/column ordering and ZIP metadata are ignored. Column-only changes count once, without inflating modified-row totals. Whole-file additions/deletions count once; their row totals appear in Before/After. Duplicate or missing keys are reported as not compared. Values are compared as strings.

Snapshots are copied before comparison; downloaded_at records local snapshot capture time, not an upstream download time.

- Base SHA-256: `812c7d472ff116024ca1e0a7ff6e28662f762ca09265da8d5c7e9f6241cf8a45`
- New SHA-256: `61676fea58a92ace8e60309bfa306b7e0a1d9f3e997d6ec185a1add674b349f8`
