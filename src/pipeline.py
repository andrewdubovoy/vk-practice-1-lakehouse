#!/usr/bin/env python3
"""PR1: reproducible local lakehouse, ELT and storage/aggregation benchmark.
Default pipeline has no third-party dependencies. DuckDB/Parquet and MinIO/S3 are optional.
"""
from __future__ import annotations

import argparse
import bz2
import csv
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import gzip
import hashlib
import json
import lzma
import os
from pathlib import Path
import platform
import random
import shutil
import sqlite3
import statistics
import sys
import time
from collections import Counter, defaultdict

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / 'data'
RESULTS = ROOT / 'results'
BRONZE = DATA / 'bronze'
SILVER = DATA / 'silver'
GOLD = DATA / 'gold'
BENCH = DATA / 'benchmarks'

RAW_FIELDS = ['order_id','order_date','region','category','product','quantity','unit_price','discount_pct','status','customer_id']
CLEAN_FIELDS = ['order_id','order_date','year_month','region','category','product','quantity','unit_price','discount_pct','status','customer_id','net_kopeks']
REGIONS = ['Москва','Мск','московская область','Санкт-Петербург','СПб','Ленинградская область','Казань','Татарстан','Новосибирск','Сибирь','Екатеринбург','Урал']
CATEGORIES = ['Электроника','electronics','Бытовая техника','household','Одежда','fashion','Спорт','sports','Книги','books']
REGION_MAP = {
    'москва':'Москва', 'мск':'Москва','московская область':'Москва',
    'санкт-петербург':'Санкт-Петербург','спб':'Санкт-Петербург','ленинградская область':'Санкт-Петербург',
    'казань':'Казань','татарстан':'Казань',
    'новосибирск':'Новосибирск','сибирь':'Новосибирск',
    'екатеринбург':'Екатеринбург','урал':'Екатеринбург',
}
CATEGORY_MAP = {
    'электроника':'Электроника','electronics':'Электроника',
    'бытовая техника':'Бытовая техника','household':'Бытовая техника',
    'одежда':'Одежда','fashion':'Одежда',
    'спорт':'Спорт','sports':'Спорт',
    'книги':'Книги','books':'Книги'
}


def ensure_dirs():
    for d in (BRONZE, SILVER, GOLD, BENCH, RESULTS):
        d.mkdir(parents=True,exist_ok=True)


def generate_raw(n: int, seed: int = 2026):
    """Generate fictional data, deliberately inserting invalid, duplicate and rejected orders."""
    ensure_dirs()
    rng = random.Random(seed)
    path = BRONZE / 'orders_raw.csv'
    with path.open('w',encoding='utf-8',newline='') as f:
        writer = csv.DictWriter(f,RAW_FIELDS)
        writer.writeheader()
        for i in range(1,n+1):
            order_id = i - 1 if i % 97 == 0 else i
            order_date = str(date(2025,1,1) + timedelta(days=rng.randrange(365)))
            region = rng.choice(REGIONS)
            category = rng.choice(CATEGORIES)
            quantity = str(rng.randint(1,8))
            price = f'{rng.randint(250,65000) + rng.randint(0,99)/100:.2f}'
            discount = str(rng.choice(['0','0.05','0.10','0.15','0.20']))
            status = rng.choices(['paid','returned','cancelled'],weights=[91,4,5])[0]
            if i % 151 == 0: quantity = '-2'
            if i % 191 == 0: price = '0'
            if i % 211 == 0: category = ''
            if i % 401 == 0: order_date = '2025-99-99'
            if i % 331 == 0: discount = '1.25'
            writer.writerow({
                'order_id':order_id,'order_date':order_date,'region':region,
                'category':category,'product':f'SKU-{rng.randint(1,400):04d}',
                'quantity':quantity,'unit_price':price,'discount_pct':discount,
                'status':status,'customer_id':f'C{rng.randint(1,9000):06d}'
            })
    return path


def normalize(row: dict) -> tuple[dict | None, str]:
    """Return a validated paid order, with integer cents to prevent floating-point drift."""
    try:
        order_id = int(row['order_id'])
        qty = int(row['quantity'])
        price = Decimal(row['unit_price'])
        discount = Decimal(row['discount_pct'])
        order_date = date.fromisoformat(row['order_date'])
    except (TypeError, ValueError, KeyError, InvalidOperation):
        return None, 'некорректный тип/дата'
    if order_id <= 0 or qty <= 0 or price <= 0 or not (Decimal('0') <= discount <= Decimal('1')):
        return None, 'недопустимые значения'
    region = REGION_MAP.get(row.get('region','').strip().lower())
    category = CATEGORY_MAP.get(row.get('category','').strip().lower())
    if not region or not category:
        return None, 'неизвестный регион/категория'
    if row.get('status') != 'paid':
        return None, 'неоплаченный/возврат'
    total = (price * qty * (Decimal('1') - discount)).quantize(Decimal('0.01'),rounding=ROUND_HALF_UP)
    net_kopeks = int(total * 100)
    return {
        'order_id':order_id,'order_date':order_date.isoformat(),
        'year_month':order_date.strftime('%Y-%m'),
        'region':region,'category':category,
        'product':row['product'].strip(),'quantity':qty,
        'unit_price':str(price),'discount_pct':str(discount),
        'status':'paid','customer_id':row['customer_id'].strip(),
        'net_kopeks':net_kopeks
    }, 'ok'


def transform(raw_path: Path):
    ensure_dirs()
    silver_path = SILVER / 'orders_clean.csv'
    rejects_path = SILVER / 'rejected_orders.csv'
    reasons = Counter()
    seen = set()
    customers = set()
    count = 0
    totals = defaultdict(lambda: [0,0,0])  # orders, qty, kopeks
    with raw_path.open('r',encoding='utf-8',newline='') as src, \
         silver_path.open('w',encoding='utf-8',newline='') as target, \
         rejects_path.open('w',encoding='utf-8',newline='') as rejects:
        reader = csv.DictReader(src)
        writer = csv.DictWriter(target,CLEAN_FIELDS)
        reject_writer = csv.DictWriter(rejects,RAW_FIELDS+['reject_reason'])
        writer.writeheader()
        reject_writer.writeheader()
        for raw in reader:
            clean, reason = normalize(raw)
            if clean is not None:
                if clean['order_id'] in seen:
                    reason = 'дубликат order_id'
                else:
                    seen.add(clean['order_id'])
                    customers.add(clean['customer_id'])
                    writer.writerow(clean)
                    key = (clean['year_month'],clean['region'],clean['category'])
                    bucket = totals[key]
                    bucket[0] += 1
                    bucket[1] += clean['quantity']
                    bucket[2] += clean['net_kopeks']
                    count += 1
                    continue
            reasons[reason] += 1
            reject_writer.writerow({**raw,'reject_reason':reason})
    gold_path = GOLD / 'sales_monthly.csv'
    with gold_path.open('w',encoding='utf-8',newline='') as f:
        w = csv.writer(f)
        w.writerow(['year_month','region','category','orders','quantity','revenue_rub'])
        for (month,region,category),(orders,qty,total) in sorted(totals.items()):
            w.writerow([month,region,category,orders,qty,f'{Decimal(total)/100:.2f}'])
    quality = {'input_rows':count + sum(reasons.values()), 'accepted_rows':count,
               'rejected_rows':sum(reasons.values()),'rejection_reasons':dict(reasons),
               'unique_customer_count':len(customers),'gold_groups':len(totals),
               'revenue_rub':str(Decimal(sum(v[2] for v in totals.values()))/100)}
    (RESULTS/'quality.json').write_text(json.dumps(quality,ensure_ascii=False,indent=2),encoding='utf-8')
    return silver_path, quality


def summary_checksum(groups: dict) -> str:
    canonical = json.dumps(sorted((k[0],k[1],int(v[0]),int(v[1])) for k,v in groups.items()),
                           ensure_ascii=False,separators=(',',':'))
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


def aggregate_csv(file_path: Path, opener):
    groups = defaultdict(lambda: [0,0])
    with opener(file_path) as f:
        for row in csv.DictReader(f):
            key = row['region'],row['category']
            groups[key][0] += 1
            groups[key][1] += int(row['net_kopeks'])
    return summary_checksum(groups)


def aggregate_jsonl(file_path: Path):
    groups = defaultdict(lambda: [0,0])
    with file_path.open('r',encoding='utf-8') as f:
        for line in f:
            row=json.loads(line)
            key=(row['region'],row['category'])
            groups[key][0]+=1
            groups[key][1]+=int(row['net_kopeks'])
    return summary_checksum(groups)


def aggregate_sqlite(path: Path):
    with sqlite3.connect(path) as conn:
        rows=conn.execute('SELECT region, category, COUNT(*), SUM(net_kopeks) FROM orders GROUP BY region, category').fetchall()
    return summary_checksum({(region,cat):[n,total] for region,cat,n,total in rows})


def median_runtime(fn, repeats=5):
    # Each call includes reading + parsing + aggregating, not just decompression.
    fn()  # warm-up; results are discarded
    durations=[]
    for _ in range(repeats):
        begin=time.perf_counter()
        actual=fn()
        durations.append((time.perf_counter()-begin)*1000)
    return round(statistics.median(durations),3),actual


def benchmark(silver_path: Path,repeats=5,with_parquet=False):
    ensure_dirs()
    data=silver_path.read_bytes()
    clean_rows=list(csv.DictReader(data.decode('utf-8').splitlines()))
    baseline = aggregate_csv(silver_path,lambda p:p.open('r',encoding='utf-8',newline=''))
    result=[]
    cases=[
        ('CSV без сжатия','orders.csv',lambda p: p.write_bytes(data),lambda p:aggregate_csv(p,lambda p:p.open('r',encoding='utf-8',newline='')),'Python csv'),
        ('CSV + gzip','orders.csv.gz',lambda p: gzip.open(p,'wb',compresslevel=6).write(data),lambda p:aggregate_csv(p,lambda p:gzip.open(p,'rt',encoding='utf-8',newline='')),'Python csv'),
        ('CSV + bzip2','orders.csv.bz2',lambda p: bz2.open(p,'wb',compresslevel=9).write(data),lambda p:aggregate_csv(p,lambda p:bz2.open(p,'rt',encoding='utf-8',newline='')),'Python csv'),
        ('CSV + xz','orders.csv.xz',lambda p: lzma.open(p,'wb',preset=6).write(data),lambda p:aggregate_csv(p,lambda p:lzma.open(p,'rt',encoding='utf-8',newline='')),'Python csv'),
    ]
    for label,name,writer,reader,engine in cases:
        dest=BENCH/name
        t0=time.perf_counter()
        writer(dest)
        write_ms=round((time.perf_counter()-t0)*1000,3)
        read_ms,checksum=median_runtime(lambda:reader(dest),repeats)
        result.append({'format':label,'file':str(dest.relative_to(ROOT)),
                       'bytes':dest.stat().st_size,'write_ms':write_ms,
                       'aggregate_ms_median':read_ms,'engine':engine,
                       'checksum_match':checksum==baseline})
    # JSON Lines: one record per line, same dataset, stored without compression.
    dest=BENCH/'orders.jsonl'
    t0=time.perf_counter()
    with dest.open('w',encoding='utf-8') as f:
        for item in clean_rows:
            f.write(json.dumps(item,ensure_ascii=False,separators=(',',':'))+'\n')
    write_ms=round((time.perf_counter()-t0)*1000,3)
    read_ms,checksum=median_runtime(lambda:aggregate_jsonl(dest),repeats)
    result.append({'format':'JSON Lines','file':str(dest.relative_to(ROOT)),
                   'bytes':dest.stat().st_size,'write_ms':write_ms,
                   'aggregate_ms_median':read_ms,'engine':'Python json',
                   'checksum_match':checksum==baseline})
    # SQLite DB file as another local storage format; aggregation uses SQL, so engine differs.
    dest=BENCH/'orders.sqlite'
    dest.unlink(missing_ok=True)
    t0=time.perf_counter()
    with sqlite3.connect(dest) as conn:
        conn.execute('CREATE TABLE orders (region TEXT NOT NULL, category TEXT NOT NULL, net_kopeks INTEGER NOT NULL)')
        conn.executemany('INSERT INTO orders VALUES (?,?,?)',((r['region'],r['category'],int(r['net_kopeks'])) for r in clean_rows))
        conn.commit()
    write_ms=round((time.perf_counter()-t0)*1000,3)
    read_ms,checksum=median_runtime(lambda:aggregate_sqlite(dest),repeats)
    result.append({'format':'SQLite','file':str(dest.relative_to(ROOT)),
                   'bytes':dest.stat().st_size,'write_ms':write_ms,
                   'aggregate_ms_median':read_ms,'engine':'SQLite SQL',
                   'checksum_match':checksum==baseline})
    optional_status = 'не запускался (флаг --parquet не установлен)'
    if with_parquet:
        try:
            import duckdb
        except ImportError:
            optional_status = 'не запускался: модуль duckdb отсутствует в среде'
        else:
            optional_status='выполнен'
            with duckdb.connect(':memory:') as conn:
                conn.execute('CREATE TABLE orders AS SELECT * FROM read_csv_auto(?)',[str(silver_path)])
                for codec in ('SNAPPY','ZSTD','UNCOMPRESSED'):
                    dest=BENCH/f'orders_{codec.lower()}.parquet'
                    t0=time.perf_counter()
                    conn.execute(f"COPY orders TO '{dest.as_posix()}' (FORMAT PARQUET, COMPRESSION '{codec}')")
                    write_ms=round((time.perf_counter()-t0)*1000,3)
                    def query():
                        rows=conn.execute(f"SELECT region, category, COUNT(*), SUM(net_kopeks) FROM read_parquet('{dest.as_posix()}') GROUP BY 1,2").fetchall()
                        return summary_checksum({(region,cat):[n,total] for region,cat,n,total in rows})
                    read_ms,checksum=median_runtime(query,repeats)
                    result.append({'format':'Parquet + '+codec,'file':str(dest.relative_to(ROOT)),
                                   'bytes':dest.stat().st_size,'write_ms':write_ms,
                                   'aggregate_ms_median':read_ms,'engine':'DuckDB SQL',
                                   'checksum_match':checksum==baseline})
    meta={
        'generated_at':time.strftime('%Y-%m-%dT%H:%M:%S%z'),
        'os':platform.platform(),'python':sys.version.split()[0],
        'cpu':platform.processor() or 'not reported','repeats':repeats,
        'method':'write once; 1 warm-up + N timed aggregates; median milliseconds; no cache flush',
        'baseline_sha256':baseline,'parquet_status':optional_status,
        'clean_rows':len(clean_rows),'results':result
    }
    (RESULTS/'benchmark.json').write_text(json.dumps(meta,ensure_ascii=False,indent=2),encoding='utf-8')
    return meta


def upload_to_s3():
    """Upload bronze/silver/gold as object-storage layers; requires local MinIO + minio SDK."""
    try:
        from minio import Minio
    except ImportError as exc:
        raise SystemExit('Для S3 требуется: pip install minio') from exc
    client=Minio(os.environ.get('MINIO_ENDPOINT','localhost:9000'),
                 access_key=os.environ.get('MINIO_ACCESS_KEY','minioadmin'),
                 secret_key=os.environ.get('MINIO_SECRET_KEY','minioadmin'),
                 secure=os.environ.get('MINIO_SECURE','false').lower()=='true')
    bucket=os.environ.get('MINIO_BUCKET','lakehouse-pr1')
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    uploaded=[]
    for folder in (BRONZE,SILVER,GOLD):
        for file in folder.rglob('*'):
            if file.is_file():
                obj=file.relative_to(DATA).as_posix()
                client.fput_object(bucket,obj,str(file))
                uploaded.append(f's3://{bucket}/{obj}')
    (RESULTS/'s3_uploaded.json').write_text(json.dumps(uploaded,ensure_ascii=False,indent=2),encoding='utf-8')
    return uploaded


def write_report(quality,bench):
    lines=[
        '# Практическая работа №1',
        '',
        '**Тема:** Развёртывание локального Lakehouse, ELT-преобразование и бенчмарк форматов/сжатия',
        '',
        '**Выполнил:** Дубовой А. М.  ','**Группа:** БИВТ-24-ПАУ-2',
        '',
        '## 1. Вариант и исходные данные',
        '',
        '**Демонстрационный вариант:** аналитика розничных продаж. Официальный вариант из Google Drive не использовался; содержимое Drive не открывалось и не менялось.',
        'Данные искусственно сгенерированы с фиксированным seed=2026, не являются реальными продажами.',
        '',
        f"В bronze записано **{quality['input_rows']:,}** заказов; в silver после очистки — **{quality['accepted_rows']:,}**, отклонено — **{quality['rejected_rows']:,}**.",
        f"Групп в витрине gold (месяц × регион × категория): **{quality['gold_groups']}**. Общая учтённая выручка: **{quality['revenue_rub']} ₽**.",
        '',
        '## 2. Архитектура и ELT',
        '',
        '```text',
        'Генератор → data/bronze/orders_raw.csv',
        '                   ↓ Extract + Load',
        '        очистка / валидация / нормализация',
        '                   ↓ Transform',
        '        data/silver/orders_clean.csv',
        '                   ↓ Aggregate',
        '        data/gold/sales_monthly.csv',
        '                   ↓ Benchmark',
        '        CSV / gzip / bzip2 / xz / JSONL / SQLite',
        '        (+ Parquet SNAPPY/ZSTD/UNCOMPRESSED при наличии DuckDB)',
        '```',
        '',
        'Локальный объектный слой: **MinIO (S3 API)** через `docker compose up -d minio`; выгрузка слоёв — `--s3`.',
        'Аналитический движок для Parquet и SQL — **DuckDB** (опциональный режим `--parquet`).',
        'В текущем запуске MinIO/S3 и DuckDB не подтверждены, если не созданы `results/s3_uploaded.json` и строки Parquet в `results/benchmark.json`.',
        '',
        'Очистка: отбрасываются неоплаченные и отменённые заказы, ошибки типов и дат, цены/количество ≤ 0, скидки вне [0; 1],',
        'неизвестные категории/регионы и дубликаты `order_id`. Нормализация: алиасы регионов и категорий приводятся к эталонным значениям.',
        'Обогащение: `year_month` и `net_kopeks`, выручка с учётом скидки рассчитывается Decimal с округлением до копейки.',
        'Агрегирование: число оплаченных заказов, число единиц и сумма выручки по месяцу, региону и товарной категории.',
        '',
        '### Контроль качества',
        '',
        '| Причина отклонения | Строк |','|---|---:|'
    ]
    for reason,n in sorted(quality['rejection_reasons'].items()):
        lines.append(f'| {reason} | {n:,} |')
    lines += [
        '',
        '## 3. Методология измерений',
        '',
        f"Среда: `{bench['os']}`; Python `{bench['python']}`. Число повторений: **{bench['repeats']}**.",
        'Во всех форматах хранится одна и та же очищенная таблица. Время записи измеряется однократно по `perf_counter()`',
        'при преобразовании уже готовой таблицы; время агрегации измеряется после одного прогрева и представлено **медианой**',
        f"по {bench['repeats']} прогонам. Для текстовых форматов измеряются чтение, декодирование, парсинг и группировка.",
        'Для SQLite/Parquet используется SQL-движок: различия движков влияют на время, поэтому цифры не являются «чистым» сравнением кодеков.',
        'Системный файловый кэш не очищался, аппаратные условия не фиксировались; переносить измерения на другую машину нельзя.',
        'Правильность проверяется совпадением SHA-256 контрольной суммы агрегатов (группировка по региону и категории, число заказов и выручка).',
        '',
        '## 4. Фактические результаты бенчмарка',
        '',
        '| Формат / кодек | Размер, МБ | Запись, мс | Чтение + агрегация, мс (медиана) | Агрегаты совпали? |',
        '|---|---:|---:|---:|:---:|'
    ]
    for x in bench['results']:
        lines.append(f"| {x['format']} | {x['bytes']/1048576:.3f} | {x['write_ms']:.3f} | {x['aggregate_ms_median']:.3f} | {'да' if x['checksum_match'] else 'НЕТ'} |")
    lines += [
        '',
        f"**Parquet:** {bench['parquet_status']}.",
        '',
        '### Интерпретация',
        '',
    ]
    smallest=min(bench['results'],key=lambda x:x['bytes'])
    fastest=min(bench['results'],key=lambda x:x['aggregate_ms_median'])
    lines.extend([
        f"Минимальный объём среди реально измеренных форматов: **{smallest['format']}** ({smallest['bytes']/1048576:.3f} МБ).",
        f"Наименьшая медиана чтения и агрегации: **{fastest['format']}** ({fastest['aggregate_ms_median']:.3f} мс).",
        'Победители по размеру и скорости могут различаться из-за стоимости декомпрессии, способа хранения и SQL-движка.',
        '',
        '## 5. Выводы и воспроизводимость',
        '',
        'Реализованы генерация raw-слоя, валидация и нормализация, витрина агрегатов, проверка корректности и измерение',
        'нескольких форматов/кодеков. Для запуска локального S3 и Parquet даны Docker Compose и дополнительные флаги;',
        'эти компоненты нельзя считать проверенными, пока они не запущены на целевой машине.',
        '',
        'Быстрый запуск без дополнительных пакетов из корня проекта:',
        '',
        '```bash',
        'python src/pipeline.py --rows 40000',
        '```',
        '',
        'Для дополнительных измерений Parquet: `pip install duckdb && python src/pipeline.py --rows 40000 --parquet`.',
        'Для MinIO: `docker compose up -d minio && pip install minio && python src/pipeline.py --rows 40000 --s3`.',
        'Файл `results/benchmark.json` содержит полные цифры и параметры замера. Перегенерация перезапишет данные и отчёт.',
        '',
        '**Область ограничения:** официальный вариант/шаблон преподавателя не был прочитан; отчёт основан на демонстрационной предметной области.',
    ])
    (ROOT/'ОТЧЕТ.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')


def main():
    parser=argparse.ArgumentParser(description='Local Lakehouse ELT & reproducible benchmark')
    parser.add_argument('--rows',type=int,default=40000,help='Number of generated raw orders')
    parser.add_argument('--repeats',type=int,default=5,help='Number of timed aggregation repeats')
    parser.add_argument('--parquet',action='store_true',help='Also measure DuckDB Parquet formats if duckdb installed')
    parser.add_argument('--s3',action='store_true',help='Upload bronze/silver/gold to local MinIO')
    args=parser.parse_args()
    if args.rows<100 or args.repeats<1:
        parser.error('--rows >= 100 and --repeats >= 1 required')
    t0=time.perf_counter()
    raw=generate_raw(args.rows)
    silver,quality=transform(raw)
    bench=benchmark(silver,args.repeats,args.parquet)
    if args.s3:
        upload_to_s3()
    write_report(quality,bench)
    print(json.dumps({'status':'OK','elapsed_seconds':round(time.perf_counter()-t0,2),
                      'raw':quality['input_rows'],'clean':quality['accepted_rows'],
                      'rejected':quality['rejected_rows'],'formats':[x['format'] for x in bench['results']],
                      'all_checksums_equal':all(x['checksum_match'] for x in bench['results']),
                      'report':str(ROOT/'ОТЧЕТ.md')},ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()
