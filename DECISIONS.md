# Qerar jurnali

## 1. Partition sayi: shuffle.partitions = 8 (200 yox)
- Secim: bu data ucun `spark.sql.shuffle.partitions=8`.
- Redd edilen: standart 200.
- Sebeb: eyni aqreqasiya 200 ile 3.34 s, 8 ile 1.57 s cekdi (2 nuve). Netice cemi 1008 setirdir, 200 partition-un cogu praktiki bosdur ve her biri ayrica task baslatma xerci yaradir. Daha boyuk data ve ya daha cox nuve olsa, bu secim yeniden olculmelidir.

## 2. Join strategiyasi: zonalar ucun broadcast join
- Secim: `broadcast(zones)` (121 setir).
- Redd edilen: SortMergeJoin (standart, broadcast-siz).
- Sebeb: broadcast 2.51 s, SortMergeJoin 6.17 s (2.5x). Zona cedveli cox kicikdir, 5 milyonluq trips cedvelini zona uzre shuffle ve sort etmek lazim gelmir. Planda `BroadcastHashJoin` gorundu.

## 3. Partition acari: gun (zona yox)
- Secim: data lake `day` uzre partitionlanir (84 qovluq), yazmadan evvel `repartition("day")` (84 fayl).
- Redd edilen: `pickup_zone` ve ya ay uzre partition.
- Sebeb: zona uzre partition skew-i fayl sisteminde tekrarlayardi: zona 14 datanin 36.54%-i olardi. Ay uzre cemi 3 qovluq olardi ve bir gun ucun sorgu butun ayi oxuyardi. Gun uzre sorgularda partition pruning (True) yalniz lazim olan qovluqu oxuyur.

## 4. Skew ucun salting K = 16
- Secim: `salt = pmod(hash(trip_id), 16)`, iki merheleli aqreqasiya.
- Redd edilen: yalniz `repartition(..., "pickup_zone")` ve ya partition sayini artirmaq.
- Sebeb: hash(zona) hemise eyni partition-a dusur: zona 14 (36.54%) bir task-a gedir, partition sayi artsa da bolunmur. Salting zonani 16 hisseye bolur: naive stage-de max task 1518 ms idi, salting ile 44 ms.

## 5. AQE olcmeler zamani sondurulur
- Secim: addim 3-5 olcmelerinde `spark.sql.adaptive.enabled=false`.
- Redd edilen: AQE aciq (standart).
- Sebeb: AQE aciqken Spark icra zamani SortMergeJoin-i broadcast-a cevire ve 200 partition-u birlesdire biler, bu halda sorgularin ferqi olculmez.
