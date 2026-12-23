from common import ROOT, get_sid, load_json


def sec(block):
    return f"{block['median_s']:.2f}"


def main():
    sid = get_sid()
    s1, s2, s3, s4, s5, s6 = (load_json(f"step{i}.json") for i in range(1, 7))
    st = s2["stats"]
    sh = s5["shuffle_partitions"]
    t200, t8 = sh["200"]["time"]["median_s"], sh["8"]["time"]["median_s"]
    best_sh = 8 if t8 < t200 else 200
    bc, smj = s3["time_broadcast"]["median_s"], s3["time_smj"]["median_s"]
    nc, wc = s5["no_cache"]["median_s"], s5["with_cache"]["median_s"]
    duck, spark_q = s6["duckdb_query"]["median_s"], s6["spark_query"]["median_s"]
    cache_mb = s5["cache_storage"][0]["memory_mb"] if isinstance(s5["cache_storage"], list) and s5["cache_storage"] else "?"
    raw_pay = "\n".join(f"| {k} | {v:,} |" for k, v in s2["raw_payment_values"].items())
    norm_pay = ", ".join(f"{k}: {v:,}" for k, v in s2["normalized_payment_values"].items())
    g_tasks, n_tasks, s_tasks = s4["groupby_naive_tasks"], s4["top3_naive_tasks"], s4["top3_salted_tasks"]
    rpp = s4["rows_per_partition"]

    report = f"""# Hesabat — Hefte 5 (ID: {sid})

## 1. Hazirliq
- Komputer: **{s1['cpu_cores']} nuve, {s1['ram_gb']} GB RAM**. Spark {s1['spark_version']}, `{s1['master']}`, sessiya adi `{s1['app_name']}`.
- `trips`: **{s1['trips_rows']:,} setir**, `rdd.getNumPartitions()` = **{s1['trips_partitions']}**; `zones`: {s1['zones_rows']} setir. `spark.sql.shuffle.partitions` standart deyeri {s1['shuffle_partitions_default']}.
- Sxem:
```
{s1['schema'].strip()}
```

## 2. Temizleme (Python UDF yoxdur)
| Problem | Say | Qayda |
|---|---:|---|
| Menfi `fare` | {st['negative_fare']:,} | Etibarsiz gedish, silinir (`fare > 0` saxlanir) |
| `distance_km <= 0` | {st['zero_distance']:,} | Mesafesiz gedish, silinir |
| NULL (fare, distance, zona) | {st['null_fare'] + st['null_distance'] + st['null_zone']} | Yoxdur |
| Tekrarlanan `trip_id` | {st['rows'] - st['distinct_trip_id']} | Yoxdur |
| `payment` yazilis ferqi (boslug ve ya boyuk herf) | {st['payment_not_normalized']:,} | `lower(trim(payment))` |

`payment` xam deyerleri:

| Deyer | Say |
|---|---:|
{raw_pay}

Normallasmadan sonra (temiz setirlerde): {norm_pay}.
Cemi silinen: **{s2['removed_rows']:,}** setir ({s2['removed_pct']}%), temiz: **{s2['cleaned_rows']:,}**.

## 3. Join ve aqreqasiya
- Zonalar `broadcast` ile elave olundu, netice: rayon x gun ({s3['result_rows']} setir: gediş sayi, gelir, orta mesafe). Spark SQL versiyasi eyni neticeni verdi: **{s3['dataframe_equals_sql']}**. Join sonrasi setir sayi temiz setir sayina beraberdir ({s3['joined_rows']:,}).
- `explain()`: broadcast variantinda **BroadcastHashJoin**, broadcast-siz variantda **SortMergeJoin** (`results/step3_plan_*.txt`).

| Variant | Median muddet (s) |
|---|---:|
| Broadcast join | {bc:.2f} |
| Broadcast-siz (SortMergeJoin) | {smj:.2f} |

Broadcast {smj / bc:.1f} defe {'suretlidir' if bc < smj else 'yavasdir'}: kicik cedveli (121 setir) butun executor-lara gondermek boyuk cedveli zona uzre shuffle etmekden ucuzdur. AQE sondurulub ki, Spark icra zamani SortMergeJoin-i ozu broadcast-a cevirmesin.

## 4. Skew
- Skew-a sebeb olan zona: **{s4['hot_zone']}** — **{s4['hot_zone_rows']:,} setir, butun datanin {s4['hot_zone_share_pct']}%-i**. Diger zonalarin medianı {s4['median_other_zone_rows']:,.0f} setirdir ({s4['hot_over_median_other']}x ferq).
- `repartition(200, "pickup_zone")` sonra partition basina setir: maksimum {rpp['max']:,}, median {rpp['median']:,.0f} ({rpp['non_empty_partitions']} qeyri-bos partition).
- Sade `groupBy` (count, sum, avg, max): netice stage-inde max task {g_tasks['max_ms']} ms, median {g_tasks['median_ms']:.0f} ms — skew **gorunmur**, cunki Spark shuffle-dan evvel her task daxilinde qismen aqreqasiya edir (map-side combine) ve zonanin butun setirleri yox, bir setri shuffle olunur.
- Skew-in gorunmesi ucun qismen aqreqasiya ile azalmayan emeliyyat secildi: her zona ucun en yuksek 3 gedish haqqi (`collect_list` + `sort_array`). Netice stage-i: **naive** — max task **{n_tasks['max_ms']} ms**, median {n_tasks['median_ms']:.0f} ms ({n_tasks['max_over_median']}x); **salting (K={s4['salt']})** — max task {s_tasks['max_ms']} ms, median {s_tasks['median_ms']:.0f} ms ({s_tasks['max_over_median']}x).
- Iki merheleli salting neticesi naive ile **eynidir**: sade groupBy ucun {s4['groupby_equal']}, top-3 ucun {s4['top3_equal']}.

| Emeliyyat | Naive (s) | Salting (s) |
|---|---:|---:|
| groupBy (count, sum, avg, max) | {sec(s4['groupby_naive'])} | {sec(s4['groupby_salted'])} |
| zona ucun top-3 | {sec(s4['top3_naive'])} | {sec(s4['top3_salted'])} |

Bu kompüterde salting umumi muddeti {'azaltdi' if s4['top3_salted']['median_s'] < s4['top3_naive']['median_s'] else 'azaltmadi'}: {s1['cpu_cores']} nuve ile butun task-lar ardicil islenir ve salting elave merhele ve shuffle elave edir. Salting-in esas qazanci cox nuveli sistemde bas verir: bir task {n_tasks['max_ms']} ms, qalanlari milisaniyeler cekirse, butun is en uzun task-i gozleyir; salting bu yuku {s4['salt']} hisseye bolur.

## 5. Performans parametrleri (AQE sondurulub)
| `spark.sql.shuffle.partitions` | Median muddet (s) | Netice stage-inde task sayi |
|---:|---:|---:|
| 200 | {t200:.2f} | {sh['200']['tasks']['tasks']} |
| 8 | {t8:.2f} | {sh['8']['tasks']['tasks']} |

Bu data ucun **{best_sh}** daha suretlidir: shuffle-dan sonra ne qeder az task olarsa, task baslatma ve planlasdirma xerci o qeder az olur; netice ancaq {int(s3['result_rows'])} setirlikdir.

| Iki aqreqasiya | Median muddet (s) |
|---|---:|
| `cache()` olmadan | {nc:.2f} |
| `cache()` ile (doldurma daxil) | {wc:.2f} |

Cache {'faydali oldu' if wc < nc else 'fayda vermedi'}: oxunan data kicikdir ve Parquet oxumasi ucuzdur, cache-in doldurulmasi (**{cache_mb} MB** yaddas, Spark UI Storage) iki aqreqasiyanin qazancindan cox cekdi. Cache scan baha olanda ve DataFrame cox defe istifade olunanda ise yarayir.

## 6. Data lake
Temiz data `day` uzre partitionlanmis Parquet kimi yazildi.

| Yazma usulu | Gun qovluqlari | Parquet fayllari | Olcu (MB) | Yazma (s) |
|---|---:|---:|---:|---:|
| `partitionBy("day")` | {s6['naive']['day_folders']} | {s6['naive']['parquet_files']} | {s6['naive']['size_mb']} | {s6['write_naive_s']} |
| `repartition("day")` + `partitionBy("day")` | {s6['compact']['day_folders']} | {s6['compact']['parquet_files']} | {s6['compact']['size_mb']} | {s6['write_compact_s']} |

Her task oz setirlerini gun qovluqlarina ayrica fayl kimi yazir; input partition sayi cox olduqda `repartition("day")` olmadan bir gun ucun bir nece kicik fayl yaranir (kicik fayl problemi).

- **Partition pruning:** `{sample_day if (sample_day := '2026-02-10') else ''}` gununu filtrleyen sorgunun planinda `PartitionFilters: [isnotnull(day), (day = 2026-02-10)]` var (`results/step6_plan_pruning.txt`): **{s6['pruning_in_plan']}**. Bir gun {s6['one_day_rows']:,} setirdir; muddet {sec(s6['pruning'])} s, butun lake {sec(s6['full_scan'])} s.

### Spark lazim idi, yoxsa DuckDB?
| Sorgu (rayon x gun) | Muddet (s) |
|---|---:|
| Spark (sessiya acilmasi xaric) | {spark_q:.2f} |
| Spark (sessiya acilmasi: {s6['spark_startup_s']} s elave) | {spark_q + s6['spark_startup_s']:.2f} |
| DuckDB | {duck:.2f} |

DuckDB neticesi Spark ile eynidir: **{s6['duckdb_same_result']}**. Data {s1['trips_rows']:,} setir ve Parquet olcusu {s6['compact']['size_mb']} MB-dir, bu kompüterin yaddasina rahat sigir. DuckDB {spark_q / duck:.1f} defe suretlidir ve sessiya acilmasi gozlenilmir, ona gore bu data ucun **DuckDB kifayet edirdi**. Spark data bir masinin yaddasina/diskine sigmayanda ve ya klasterde isleyende ustunluk qazanir.

## 7. Maraqli meslehetler
- `explain("formatted")`: fiziki plani nomrelenmis addimlarla oxuyub `BroadcastHashJoin` ve `SortMergeJoin` ferqini planda gordum.
- `F.spark_partition_id()`: zona uzre repartition sonrasi partition basina setir sayini (maks. {rpp['max']:,}, median {rpp['median']:,.0f}) reqemle gordum.
- `setJobDescription`: Spark UI-da her job-un hansi addima aid oldugu dərhal bilinir.
- AQE-ni sondurmek: AQE olmadan 200 partition-un hamisi ayrica task kimi islenir; AQE acikken Spark onlari ozu birlesdirerdi.
- DuckDB ile eyni aqreqasiya: boyuk data anlayisinin masinin imkanindan asili oldugunu olcdum.

## Maraqli sual: 16 nuveli komputerde bir task 30 s, qalan 15 task 1 s
Is **~30 saniye** cekir: 15 task 1 saniyeye bitir, qalan 15 nuve 29 saniye bos qalir, bir task bolunmur. Skew-da cemi is yox, en uzun task muddeti mueyyen edir; salting en uzun task-i kicik hisselere bolur.
"""
    (ROOT / "REPORT.md").write_text(report, encoding="utf-8")

    decisions = f"""# Qerar jurnali

## 1. Partition sayi: shuffle.partitions = {best_sh} (200 yox)
- Secim: bu data ucun `spark.sql.shuffle.partitions={best_sh}`.
- Redd edilen: standart {200 if best_sh == 8 else 8}.
- Sebeb: eyni aqreqasiya 200 ile {t200:.2f} s, 8 ile {t8:.2f} s cekdi ({s1['cpu_cores']} nuve). Netice cemi {s3['result_rows']} setirdir, 200 partition-un cogu praktiki bosdur ve her biri ayrica task baslatma xerci yaradir. Daha boyuk data ve ya daha cox nuve olsa, bu secim yeniden olculmelidir.

## 2. Join strategiyasi: zonalar ucun broadcast join
- Secim: `broadcast(zones)` (121 setir).
- Redd edilen: SortMergeJoin (standart, broadcast-siz).
- Sebeb: broadcast {bc:.2f} s, SortMergeJoin {smj:.2f} s ({smj / bc:.1f}x). Zona cedveli cox kicikdir, 5 milyonluq trips cedvelini zona uzre shuffle ve sort etmek lazim gelmir. Planda `BroadcastHashJoin` gorundu.

## 3. Partition acari: gun (zona yox)
- Secim: data lake `day` uzre partitionlanir ({s6['compact']['day_folders']} qovluq), yazmadan evvel `repartition("day")` ({s6['compact']['parquet_files']} fayl).
- Redd edilen: `pickup_zone` ve ya ay uzre partition.
- Sebeb: zona uzre partition skew-i fayl sisteminde tekrarlayardi: zona {s4['hot_zone']} datanin {s4['hot_zone_share_pct']}%-i olardi. Ay uzre cemi 3 qovluq olardi ve bir gun ucun sorgu butun ayi oxuyardi. Gun uzre sorgularda partition pruning ({s6['pruning_in_plan']}) yalniz lazim olan qovluqu oxuyur.

## 4. Skew ucun salting K = {s4['salt']}
- Secim: `salt = pmod(hash(trip_id), {s4['salt']})`, iki merheleli aqreqasiya.
- Redd edilen: yalniz `repartition(..., "pickup_zone")` ve ya partition sayini artirmaq.
- Sebeb: hash(zona) hemise eyni partition-a dusur: zona {s4['hot_zone']} ({s4['hot_zone_share_pct']}%) bir task-a gedir, partition sayi artsa da bolunmur. Salting zonani {s4['salt']} hisseye bolur: naive stage-de max task {n_tasks['max_ms']} ms idi, salting ile {s_tasks['max_ms']} ms.

## 5. AQE olcmeler zamani sondurulur
- Secim: addim 3-5 olcmelerinde `spark.sql.adaptive.enabled=false`.
- Redd edilen: AQE aciq (standart).
- Sebeb: AQE aciqken Spark icra zamani SortMergeJoin-i broadcast-a cevire ve 200 partition-u birlesdire biler, bu halda sorgularin ferqi olculmez.
"""
    (ROOT / "DECISIONS.md").write_text(decisions, encoding="utf-8")
    print("REPORT.md ve DECISIONS.md yaradildi")


if __name__ == "__main__":
    main()
