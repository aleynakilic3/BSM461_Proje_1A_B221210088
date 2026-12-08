# -*- coding: utf-8 -*-
"""Bir Structured Streaming checkpoint'inin durumunu okur (salt okuma): hangi yığının ofsetleri yazıldı
(offsets/N — yığın başlamadan önce), hangisi tamamlandı (commits/N — çıktı yazıldıktan sonra).
Yeniden başlatmada Spark, son commits/N'den sonraki yığından devam eder; offsets/N var ama commits/N yoksa
o yığın yeniden işlenir.

Çalıştırma:
  docker compose exec araclar python is/checkpoint_ofset.py --checkpoint islenmis/_checkpoint/satis_olaylar
  (--kaydet Z8 --on yeniden_baslatma_durdurma: son commit edilen yığını ve ofset toplamını olcumler.csv'ye yazar)
"""
import argparse
import json
import sys

sys.path.insert(0, "/kit/araclar")
sys.path.insert(0, "/kit/is")
from ortak import s3

ap = argparse.ArgumentParser()
ap.add_argument("--checkpoint", required=True, help="kova/klasör, s3a:// olmadan")
ap.add_argument("--kaydet", default=None, metavar="BILESEN")
ap.add_argument("--on", default="checkpoint")
ap.add_argument("--veri", default="")
a = ap.parse_args()

kova, onek = a.checkpoint.removeprefix("s3a://").removeprefix("s3://").strip("/").split("/", 1)
istemci = s3()


def yiginlar(alt):
    anahtarlar = [o["Key"] for s in istemci.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=f"{onek}/{alt}/")
                  for o in s.get("Contents", [])]
    return sorted(int(k.rsplit("/", 1)[1]) for k in anahtarlar if k.rsplit("/", 1)[1].isdigit())


def ofsetler(n):
    govde = istemci.get_object(Bucket=kova, Key=f"{onek}/offsets/{n}")["Body"].read().decode("utf-8").splitlines()
    return json.loads(govde[-1])          # satır 1: v1, satır 2: metadata, son satır: konu → bölüm → ofset


o, c = yiginlar("offsets"), yiginlar("commits")
print(f"checkpoint s3://{kova}/{onek}")
print(f"offsets/ yığınları: {o[0] if o else '-'}..{o[-1] if o else '-'} ({len(o)} dosya)")
print(f"commits/ yığınları: {c[0] if c else '-'}..{c[-1] if c else '-'} ({len(c)} dosya)")
son_commit = c[-1] if c else None
if son_commit is not None:
    of = ofsetler(son_commit)
    toplam = sum(sum(b.values()) for b in of.values())
    print(f"son commit edilen yığın: {son_commit} · bitiş ofsetleri: {json.dumps(of, sort_keys=True)} (toplam {toplam})")
yarim = [n for n in o if n not in c]
for n in yarim:
    print(f"ofseti yazılmış ama commit edilmemiş yığın: {n} · bitiş ofsetleri: {json.dumps(ofsetler(n), sort_keys=True)} "
          f"→ yeniden başlatmada bu yığın yeniden işlenir")
if not yarim:
    print("yarım kalmış yığın yok (son offsets = son commits)")

if a.kaydet and son_commit is not None:
    from olcum import kaydet
    kaydet(a.kaydet, f"{a.on}_son_commit_yigin", son_commit, "yığın", 1, a.veri, f"s3://{kova}/{onek}/commits/")
    kaydet(a.kaydet, f"{a.on}_son_commit_ofset_toplami", toplam, "ofset", 1, a.veri,
           f"4 bölümün bitiş ofsetleri toplamı: {json.dumps(of, sort_keys=True)}; "
           f"commit edilmemiş yığın: {yarim if yarim else 'yok'}")
