# Hesabat — Hefte 5 (ID: 2026201201)

## 1. Hazirliq
- Komputer: **2 nuve, 7.8 GB RAM**. Spark 4.3.0, `local[*]`, sessiya adi `w5_2026201201`.
- `trips`: **5,107,331 setir**, `rdd.getNumPartitions()` = **3**; `zones`: 121 setir. `spark.sql.shuffle.partitions` standart deyeri 200.
- Sxem:
```
root
 |-- trip_id: long (nullable = true)
 |-- pickup_ts: timestamp_ntz (nullable = true)
 |-- pickup_zone: long (nullable = true)
 |-- distance_km: double (nullable = true)
 |-- fare: double (nullable = true)
 |-- payment: string (nullable = true)
```

## 2. Temizleme (Python UDF yoxdur)
| Problem | Say | Qayda |
|---|---:|---|
| Menfi `fare` | 10,080 | Etibarsiz gedish, silinir (`fare > 0` saxlanir) |
| `distance_km <= 0` | 14 | Mesafesiz gedish, silinir |
| NULL (fare, distance, zona) | 0 | Yoxdur |
| Tekrarlanan `trip_id` | 0 | Yoxdur |
| `payment` yazilis ferqi (boslug ve ya boyuk herf) | 1,275,338 | `lower(trim(payment))` |

`payment` xam deyerleri:

| Deyer | Say |
|---|---:|
| 'cash' | 1,276,886 |
| 'app' | 1,279,101 |
| 'card' | 1,276,006 |
| 'CARD ' | 1,275,338 |

Normallasmadan sonra (temiz setirlerde): cash: 1,274,348, app: 1,276,554, card: 2,546,335.
Cemi silinen: **10,094** setir (0.1976%), temiz: **5,097,237**.

## 3. Join ve aqreqasiya
- Zonalar `broadcast` ile elave olundu, netice: rayon x gun (1008 setir: gediş sayi, gelir, orta mesafe). Spark SQL versiyasi eyni neticeni verdi: **True**. Join sonrasi setir sayi temiz setir sayina beraberdir (5,097,237).
- `explain()`: broadcast variantinda **BroadcastHashJoin**, broadcast-siz variantda **SortMergeJoin** (`results/step3_plan_*.txt`).

| Variant | Median muddet (s) |
|---|---:|
| Broadcast join | 2.51 |
| Broadcast-siz (SortMergeJoin) | 6.17 |

Broadcast 2.5 defe suretlidir: kicik cedveli (121 setir) butun executor-lara gondermek boyuk cedveli zona uzre shuffle etmekden ucuzdur. AQE sondurulub ki, Spark icra zamani SortMergeJoin-i ozu broadcast-a cevirmesin.

## 4. Skew
- Skew-a sebeb olan zona: **14** — **1,862,328 setir, butun datanin 36.54%-i**. Diger zonalarin medianı 26,928 setirdir (69.2x ferq).
- `repartition(200, "pickup_zone")` sonra partition basina setir: maksimum 1,862,328, median 27,066 (87 qeyri-bos partition).
- Sade `groupBy` (count, sum, avg, max): netice stage-inde max task 24 ms, median 6 ms — skew **gorunmur**, cunki Spark shuffle-dan evvel her task daxilinde qismen aqreqasiya edir (map-side combine) ve zonanin butun setirleri yox, bir setri shuffle olunur.
- Skew-in gorunmesi ucun qismen aqreqasiya ile azalmayan emeliyyat secildi: her zona ucun en yuksek 3 gedish haqqi (`collect_list` + `sort_array`). Netice stage-i: **naive** — max task **1518 ms**, median 4 ms (379.5x); **salting (K=16)** — max task 44 ms, median 4 ms (11.0x).
- Iki merheleli salting neticesi naive ile **eynidir**: sade groupBy ucun True, top-3 ucun True.

| Emeliyyat | Naive (s) | Salting (s) |
|---|---:|---:|
| groupBy (count, sum, avg, max) | 1.26 | 2.97 |
| zona ucun top-3 | 6.31 | 8.80 |

Bu kompüterde salting umumi muddeti azaltmadi: 2 nuve ile butun task-lar ardicil islenir ve salting elave merhele ve shuffle elave edir. Salting-in esas qazanci cox nuveli sistemde bas verir: bir task 1518 ms, qalanlari milisaniyeler cekirse, butun is en uzun task-i gozleyir; salting bu yuku 16 hisseye bolur.

## 5. Performans parametrleri (AQE sondurulub)
| `spark.sql.shuffle.partitions` | Median muddet (s) | Netice stage-inde task sayi |
|---:|---:|---:|
| 200 | 3.34 | 200 |
| 8 | 1.57 | 8 |

Bu data ucun **8** daha suretlidir: shuffle-dan sonra ne qeder az task olarsa, task baslatma ve planlasdirma xerci o qeder az olur; netice ancaq 1008 setirlikdir.

| Iki aqreqasiya | Median muddet (s) |
|---|---:|
| `cache()` olmadan | 4.51 |
| `cache()` ile (doldurma daxil) | 10.29 |

Cache fayda vermedi: oxunan data kicikdir ve Parquet oxumasi ucuzdur, cache-in doldurulmasi (**156.3 MB** yaddas, Spark UI Storage) iki aqreqasiyanin qazancindan cox cekdi. Cache scan baha olanda ve DataFrame cox defe istifade olunanda ise yarayir.

## 6. Data lake
Temiz data `day` uzre partitionlanmis Parquet kimi yazildi.

| Yazma usulu | Gun qovluqlari | Parquet fayllari | Olcu (MB) | Yazma (s) |
|---|---:|---:|---:|---:|
| `partitionBy("day")` | 84 | 84 | 72.6 | 16.89 |
| `repartition("day")` + `partitionBy("day")` | 84 | 84 | 72.6 | 13.19 |

Her task oz setirlerini gun qovluqlarina ayrica fayl kimi yazir; input partition sayi cox olduqda `repartition("day")` olmadan bir gun ucun bir nece kicik fayl yaranir (kicik fayl problemi).

- **Partition pruning:** `2026-02-10` gununu filtrleyen sorgunun planinda `PartitionFilters: [isnotnull(day), (day = 2026-02-10)]` var (`results/step6_plan_pruning.txt`): **True**. Bir gun 59,322 setirdir; muddet 0.83 s, butun lake 1.28 s.

### Spark lazim idi, yoxsa DuckDB?
| Sorgu (rayon x gun) | Muddet (s) |
|---|---:|
| Spark (sessiya acilmasi xaric) | 1.48 |
| Spark (sessiya acilmasi: 9.13 s elave) | 10.61 |
| DuckDB | 0.23 |

DuckDB neticesi Spark ile eynidir: **True**. Data 5,107,331 setir ve Parquet olcusu 72.6 MB-dir, bu kompüterin yaddasina rahat sigir. DuckDB 6.4 defe suretlidir ve sessiya acilmasi gozlenilmir, ona gore bu data ucun **DuckDB kifayet edirdi**. Spark data bir masinin yaddasina/diskine sigmayanda ve ya klasterde isleyende ustunluk qazanir.

## 7. Maraqli meslehetler
- `explain("formatted")`: fiziki plani nomrelenmis addimlarla oxuyub `BroadcastHashJoin` ve `SortMergeJoin` ferqini planda gordum.
- `F.spark_partition_id()`: zona uzre repartition sonrasi partition basina setir sayini (maks. 1,862,328, median 27,066) reqemle gordum.
- `setJobDescription`: Spark UI-da her job-un hansi addima aid oldugu dərhal bilinir.
- AQE-ni sondurmek: AQE olmadan 200 partition-un hamisi ayrica task kimi islenir; AQE acikken Spark onlari ozu birlesdirerdi.
- DuckDB ile eyni aqreqasiya: boyuk data anlayisinin masinin imkanindan asili oldugunu olcdum.

## Maraqli sual: 16 nuveli komputerde bir task 30 s, qalan 15 task 1 s
Is **~30 saniye** cekir: 15 task 1 saniyeye bitir, qalan 15 nuve 29 saniye bos qalir, bir task bolunmur. Skew-da cemi is yox, en uzun task muddeti mueyyen edir; salting en uzun task-i kicik hisselere bolur.
