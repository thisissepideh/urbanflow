# UrbanFlow - پایش و تحلیل بلادرنگ ترافیک شهری

```
Python Simulator → Kafka → Spark Structured Streaming → HDFS (خام + نامعتبر)
                                                     └→ ClickHouse (پردازش‌شده) → Grafana
```

## پیش‌نیاز
Docker و Docker Compose، Python 3.10+، حداقل ۱۶ گیگ RAM (حداقل ۸ گیگ برای Docker)

## اجرا (مرحله به مرحله)

```bash
# 1) بالا آوردن زیرساخت (Kafka, HDFS, ClickHouse, Grafana)
make up
# ~۱ دقیقه صبر کنید، سپس:
make status

# 2) ساخت پوشه‌های HDFS و بارگذاری جدول مرجع خیابان‌ها
make hdfs-dirs
make load-dim

# 3) اجرای Spark job (دانلود کانکتور Kafka در اولین اجرا چند دقیقه طول می‌کشد)
make job
make logs

# 4) اجرای شبیه‌ساز (ترمینال جدا)
make sim              # ۲۲۰ حسگر × یک رویداد در هر ۱۰ ثانیه ≈ ۲۲ رویداد در ثانیه
make sim-history      # تاریخچهٔ ۳ روز گذشته را در حدود ۱۸ دقیقه می‌سازد (برای داشبورد تحلیلی)، بعد خودش تمام می‌شود
make sim              # بعد از آن، داده زندهٔ لحظه‌ای

# 5) بررسی
make check
```

| سرویس | آدرس |
|---|---|
| Grafana | http://localhost:3000 (admin / admin) |
| HDFS NameNode UI | http://localhost:9870 |
| ClickHouse HTTP | http://localhost:8123 (urban / urban123) |
| Kafka (از بیرون) | localhost:29092 |

## ساختار پروژه
```
simulator/    شبیه‌ساز Python (simulator.py)
spark/        stream_job.py  (Kafka → HDFS + ClickHouse)
clickhouse/   init.sql       (DDL جدول‌ها)
grafana/      datasource + queries.sql (Queryهای آمادهٔ پنل‌ها)
data/         Tehran_Streets_By_District.csv (جدول مرجع) و sample_events.jsonl
docs/         schema.md      (قرارداد داده؛ مرجع تیم)
TEAM_PLAN.md  تقسیم کار و چک‌لیست
```

## تست‌های مهم برای دمو
1. **اعتبارسنجی:** `make check` را بزنید؛ دلیل‌های رد باید دیده شوند و رکورد خراب در ClickHouse نباشد.
2. **Failure:** `docker compose stop spark-job`، دو دقیقه صبر، `docker compose --profile job up -d spark-job`؛ Spark از آخرین offset ادامه می‌دهد و داده‌ای گم نمی‌شود.
3. **HDFS:** `docker compose exec namenode hdfs dfs -ls -R /urbanflow`
4. **Kafka:** `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic traffic-events --max-messages 5`

## عیب‌یابی
- Spark به HDFS وصل نمی‌شود: ۳۰ ثانیه تا بالا آمدن DataNode صبر کنید و `make hdfs-dirs` را دوباره بزنید.
- بعد از تغییر منطق یا Schema، خطای checkpoint: `docker compose exec namenode hdfs dfs -rm -r /urbanflow/checkpoints/*`
- حافظه کم است: نرخ شبیه‌ساز را کم کنید (`--rate 20`) و `--driver-memory` را در compose کاهش دهید.
- Query روی `traffic_aggregates_1min` تکراری نشان می‌دهد: از `FINAL` استفاده کنید.
- پنجره‌های تجمیعی دیر می‌رسند: طبیعی است (حدود ۳ دقیقه)؛ برای نمایش لحظه‌ای از `traffic_events` استفاده کنید.

## ارتقا از نسخهٔ قبلی (Schema v1 به v2)

جدول‌ها و Topic قدیمی با Schema جدید سازگار نیستند (خیابان‌های نمونه، شناسه‌های دیگر). برای شروع تمیز:
```bash
make reset          # همهٔ داده‌ها و checkpointها را پاک می‌کند
make up             # ~۱ دقیقه صبر
make hdfs-dirs
make load-dim       # باید 35864 را چاپ کند
make job
make sim            # ترمینال جدا
```

## تست با فایل Mock (Fixture)

```bash
make test-fixture   # نتیجهٔ مورد انتظار را بدون Kafka/Spark حساب می‌کند (۱۱ رد، ۸۵ ردیف معتبر)
make sim-replay     # همان فایل را به Kafka می‌فرستد؛ بعد با Queryِ چاپ‌شده در test-fixture مقایسه کنید
```

## ارتقا از نسخهٔ ۲ به ۲٫۱ (فقط اگر پروژه از قبل در حال اجراست)

ستون‌های `dim_streets` به `region_id` و `region_name` تغییر نام داده‌اند. بدون reset:
```bash
make migrate-dim    # جدول dim_streets را دوباره می‌سازد
make load-dim       # باید 35864 چاپ کند
```
و داشبورد اصلی را دوباره Import (Overwrite) کنید.
