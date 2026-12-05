# تقسیم کار ۵ نفره و چک‌لیست

| نفر | نقش | فایل‌های اصلی |
|---|---|---|
| ۱ | شبیه‌ساز و Kafka | `simulator/simulator.py`، `docs/schema.md` |
| ۲ | هستهٔ Spark | `spark/stream_job.py` (بخش‌های ۲ تا ۷) |
| ۳ | زیرساخت | `docker-compose.yml`، `Makefile`، README |
| ۴ | ذخیره‌سازی | `clickhouse/init.sql`، sink های `stream_job.py` (بخش‌های ۱، ۵، ۶، ۷) |
| ۵ | Grafana و مستندات | `grafana/`، گزارش، ارائه |

## روز ۱ تا ۲ (همه)
- [ ] ریپوی Git بسازید؛ شاخه: `p1-sim`، `p2-spark`، `p3-infra`، `p4-storage`، `p5-grafana`
- [ ] `docs/schema.md` را بخوانید و قطعی کنید (بازه‌ها، نام‌ها)
- [ ] `make up` روی یک سیستم اجرا شود و همه ببینند سرویس‌ها بالا می‌آیند

## نفر ۱
- [ ] `python simulator/simulator.py --dry-run --count 20` را اجرا و خروجی را بررسی کنید
- [ ] اجرای واقعی روی Kafka (`make sim`) و دیدن پیام‌ها با kafka-console-consumer
- [ ] تنظیم نرخ خرابی/تکراری و تست `--speedup 60` برای دیدن الگوی ساعتی
- [ ] تست قطع Kafka هنگام ارسال (باید retry کند و کرش نکند)
- [ ] افزودن شهر یا خیابان جدید در `streets.py` در صورت نیاز

## نفر ۲
- [ ] با `data/sample_events.jsonl` منطق parse و validate را بدون Kafka تست کنید (`spark.read.text`)
- [ ] هر قانون اعتبارسنجی با یک رکورد خراب تست شود (جدول کدهای رد)
- [ ] تست dedup: تعداد خروجی = معتبر − تکراری
- [ ] بررسی درستی تجمیع ۱ دقیقه‌ای با محاسبهٔ دستی چند خیابان
- [ ] بررسی حالت `append` و تأخیر نمایش پنجره‌ها

## نفر ۳
- [ ] `make up`، `make hdfs-dirs`، `make load-dim` روی سیستم تمیز کار کند
- [ ] رفع مشکلات HDFS (DataNode، شبکه) و ثبت در README
- [ ] تست failure: `docker compose stop spark-job`، ۲ دقیقه صبر، start، بررسی اینکه داده از دست نرفته
- [ ] تست `make reset` و راه‌اندازی دوباره
- [ ] نوشتن README اجرا با نمودار معماری

## نفر ۴
- [ ] بررسی Parquet خام در HDFS: ستون‌ها، پارتیشن‌ها (`hdfs dfs -ls -R /urbanflow`)
- [ ] بررسی پوشهٔ rejected و دلیل‌های رد
- [ ] بررسی جدول‌ها در ClickHouse، `FINAL`، تعداد رکورد، سرعت Query
- [ ] تست idempotency: restart با checkpoint و دیدن نبودن تکراری (بعد از `FINAL`)
- [ ] آزمون: ورودی = معتبر + نامعتبر + تکراری

## نفر ۵
- [ ] Grafana روی `localhost:3000` (admin/admin)؛ Datasource از قبل ساخته می‌شود
- [ ] داشبورد ۱ با Queryهای `grafana/queries.sql`؛ متغیر فیلتر `region` و `street`
- [ ] داشبورد Monitoring (تأخیر، رکورد معتبر/نامعتبر)
- [ ] داشبورد ۲ اختیاری: ساعات اوج، آب‌وهوا
- [ ] Export داشبوردها به JSON در `grafana/dashboards/` و commit
- [ ] گزارش نهایی و اسلایدها

## روز ۸ تا ۱۰ (یکپارچه‌سازی، همه)
- [ ] Simulator ← Kafka ← Spark ← HDFS و ClickHouse ← Grafana بدون خطا ۳۰ دقیقه کار کند
- [ ] چک‌لیست `make check` همه عدد غیرصفر نشان دهد

## تحویل
- [ ] README کامل، schema.md، نمودار معماری، اسکرین‌شات داشبوردها، دمو
