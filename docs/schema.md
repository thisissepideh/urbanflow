# قرارداد داده (Schema Contract) - نسخهٔ ۲

> این سند مرجع واحد تیم است. هر تغییری باید اینجا ثبت و به همه اطلاع داده شود.

## ۱. فیلدهای رویداد (JSON ارسالی به Kafka)

| فیلد | نوع | واحد | بازهٔ معتبر | معنا |
|---|---|---|---|---|
| `event_id` | string | - | غیرخالی و دقیقاً با قالب `evt_` + ۱۶ رقم hex (`^evt_[0-9a-f]{16}$`) | شناسهٔ یکتای رویداد؛ کلید حذف تکراری |
| `event_time` | string (ISO-8601 UTC) | - | قابل تبدیل به Timestamp، مثل `2026-11-26T08:15:30Z` | زمان وقوع رویداد (Event Time) |
| `city` | string | - | غیرخالی | نام شهر |
| `region_id` | int | - | غیرخالی؛ موجود در `Tehran_Streets_By_District` (ستون `district_id`) | شناسهٔ منطقه |
| `region_name` | string | - | غیرخالی؛ باید با `region_id` متناسب باشد (ستون `district_name`) | نام منطقه |
| `street_id` | int | - | غیرخالی؛ موجود در `Tehran_Streets_By_District` | شناسهٔ خیابان |
| `street_name` | string | - | غیرخالی؛ باید با `street_id` متناسب باشد | نام خیابان |
| `vehicle_count` | int | خودرو در یک بازهٔ نمونه‌برداری (پیش‌فرض ۱۰ ثانیه) | 0 تا 2000 | تعداد خودروهای مشاهده‌شده |
| `average_speed` | double | km/h | 0 تا 200 | میانگین سرعت خودروها |
| `traffic_density` | double | بدون واحد | 0 تا 1 | شاخص تراکم؛ 0 = خلوت، 1 = قفل کامل |
| `occupancy` | double | نسبت | 0 تا 1 | نسبت اشغال سطح یا ظرفیت مسیر |
| `weather` | string | - | یکی از `Sunny` `Cloudy` `Rainy` `Snowy` | شرایط آب‌وهوا |
| `temperature` | double | °C | -50 تا 60 | دمای هوا |
| `precipitation` | double | mm | 0 تا 200 | میزان بارش |

### قاعدهٔ سازگاری آب‌وهوا (`weather` + `temperature` + `precipitation`)

| `weather` | شرط |
|---|---|
| `Sunny` | `precipitation = 0` |
| `Cloudy` | `precipitation < 1` |
| `Rainy` | `precipitation > 0` و `temperature > 0` |
| `Snowy` | `precipitation > 0` و `temperature <= 2` |

مثال ناسازگار: برف با دمای ۳۰ درجه، آفتابی با بارش ۱۵ میلی‌متر.

## ۲. فایل مرجع `Tehran_Streets_By_District.csv`

ستون‌ها: `street_id`، `district_id`، `district_name`، `street_name`، `free_flow_speed`، `road_capacity`

| ویژگی | مقدار |
|---|---|
| تعداد ردیف | 35,864 |
| تعداد `street_id` یکتا | 22,496 (یک خیابان می‌تواند از چند منطقه عبور کند) |
| تعداد منطقه | 22 (`district_name` به شکل «منطقه N») |
| **کلید واقعی** | `(street_id, district_id)` |
| `free_flow_speed` | km/h، از 10 تا 118.7 |
| `road_capacity` | حداکثر خودرو در یک بازهٔ نمونه‌برداری، از 40 تا 2000 |

- هر `street_id` فقط یک `street_name` دارد و هر `district_id` فقط یک `district_name`.
- فایل بدون BOM و با UTF-8 در `data/` نگهداری می‌شود (نسخهٔ اصلی BOM داشت و ستون اول را خراب می‌کرد).

## ۳. شاخص‌های محاسبه‌شده

| شاخص | فرمول |
|---|---|
| `speed_drop` | `free_flow_speed - average_speed` (km/h) |
| `congestion_ratio` (رویداد) | `vehicle_count / road_capacity` |
| `traffic_intensity` (۱ دقیقه) | `avg_vehicle_count / road_capacity` |
| تجمیع ۱ دقیقه‌ای | برای هر `(street_id, region_id)`: `sum(vehicle_count)`، `avg(speed)`، `avg(density)`، `max(density)`، `count` |

## ۴. شاخص داده خراب

- یک رکورد خراب است اگر و تنها اگر یک یا چند فیلد آن نامعتبر باشند.
- هر رکورد به‌طور میانگین با احتمال **۵٪** خراب است.
- گروه‌های وابسته: (`region_id`، `region_name`)، (`street_id`، `street_name`)، (`temperature`، `weather`، `precipitation`). سایر فیلدها از هم مستقل‌اند.
- علاوه بر ۵٪ خراب (و جدا از آن): **۳٪ رکورد تکراری** (همان پیام دوباره) و **۲٪ رویداد دیررسیده** (۳۰ تا ۹۰ ثانیه قدیمی، داخل Watermark دو دقیقه‌ای).

### کدهای رد (`reject_reason`)

یک رکورد می‌تواند چند دلیل داشته باشد (جداشده با کاما).

| کد | معنا |
|---|---|
| `null_event_id` | `event_id` خالی، یا JSON ناقص |
| `bad_event_id_format` | `event_id` با قالب `evt_<16 hex>` نمی‌خواند |
| `bad_event_time` | `event_time` قابل تبدیل به Timestamp نیست |
| `missing_city` | `city` خالی |
| `bad_region_id` | `region_id` خالی یا ناموجود |
| `bad_region_name` | `region_name` خالی یا نامتناسب با `region_id` |
| `bad_street_id` | `street_id` خالی یا ناموجود |
| `bad_street_name` | `street_name` خالی یا نامتناسب با `street_id` |
| `street_not_in_region` | جفت `(street_id, region_id)` در فایل مرجع نیست (قاعدهٔ مکمل، پایین ببینید) |
| `bad_vehicle_count` | خالی، غیرعددی یا خارج 0 تا 2000 |
| `bad_average_speed` | خالی، غیرعددی یا خارج 0 تا 200 |
| `bad_traffic_density` / `bad_occupancy` | خالی، غیرعددی یا خارج 0 تا 1 |
| `bad_weather` | مقدار خارج از چهار حالت مجاز |
| `bad_temperature` / `bad_precipitation` | خالی، غیرعددی یا خارج بازه |
| `weather_inconsistent` | تناقض بین `weather`، `temperature` و `precipitation` (جدول بخش ۱) |

## ۵. نام‌گذاری‌های قطعی

| مورد | نام |
|---|---|
| Kafka Topic | `traffic-events` (۳ پارتیشن، Retention = ۲۴ ساعت، کلید = `street_id`) |
| دیتابیس ClickHouse | `urbanflow` |
| جدول‌ها | `traffic_events`، `traffic_aggregates_1min`، `dim_streets`، `pipeline_rejects` |
| HDFS خام | `/urbanflow/bronze/traffic_events/event_date=YYYY-MM-DD/hour=HH/` |
| HDFS نامعتبر | `/urbanflow/rejected/invalid_events/event_date=YYYY-MM-DD/` |
| Checkpoint ها | `/urbanflow/checkpoints/{hdfs_raw, hdfs_rejected, clickhouse_events, clickhouse_aggregates}` |

جدول `dim_streets` در ClickHouse همان ستون‌های فایل مرجع را دارد (`district_id` و `district_name`)؛ در رویدادها و جدول‌های دیگر همین دو `region_id` و `region_name` نامیده می‌شوند.

## ۶. تصمیم‌های فنی (ثبت‌شده)

- **حسگرها:** شبیه‌ساز از فایل مرجع تعداد ثابتی (پیش‌فرض ۲۲۰، یعنی ۱۰ تا از هر منطقه) `(street_id, district_id)` انتخاب می‌کند و هر حسگر هر `--interval` ثانیه (پیش‌فرض ۱۰) یک رویداد می‌فرستد. نرخ کل = `sensors / interval` (پیش‌فرض ۲۲ رویداد در ثانیه). ارسال از همهٔ ۳۵ هزار ردیف با این نرخ روی لپ‌تاپ ممکن نیست.
- **قاعدهٔ مکمل `street_not_in_region`:** سند فقط وجود `street_id` را می‌خواهد، ولی چون کلید فایل جفت `(street_id, district_id)` است و غنی‌سازی (`free_flow_speed`، `road_capacity`) به همین جفت نیاز دارد، رکوردی که جفتش در فایل نباشد رد می‌شود. اگر مدرس این را نمی‌خواهد، یک خط در `spark/stream_job.py` (لیست `reasons`) حذف می‌شود.
- همهٔ فیلدها در `from_json` به‌صورت string خوانده و بعد Cast می‌شوند، تا مقدار خراب کل رکورد را null نکند و دلیل رد قابل ثبت باشد.
- حذف تکراری: `dropDuplicates(["event_id","event_ts"])` با Watermark دو دقیقه.
- تجمیع در حالت `append`؛ هر پنجره بعد از بسته‌شدن Watermark (حدود ۳ دقیقه تأخیر) یک‌بار نوشته می‌شود. برای نمایش لحظه‌ای از `traffic_events` استفاده کنید.
- نوشتن در ClickHouse با HTTP و `foreachBatch` (at-least-once)؛ `ReplacingMergeTree` تکراری احتمالی را حذف می‌کند (در Query از `FINAL` استفاده کنید).
- شمارندهٔ `pipeline_rejects`: ردیف `reason = '__records__'` تعداد **رکوردهای** ردشده است؛ بقیهٔ ردیف‌ها تعداد دلیل‌ها (یک رکورد ممکن است چند دلیل داشته باشد).
- HDFS خام بر اساس زمان Kafka پارتیشن می‌شود (چون Payload خام هنوز Parse نشده). هر batch یک فایل می‌نویسد (`coalesce(1)`).
- نسخه‌ها: Spark 3.5.1، کانکتور `spark-sql-kafka-0-10_2.12:3.5.1`، Kafka 3.8.0، ClickHouse 24.8، Grafana 11.6.0، Hadoop 3.2.1.

## ۷. مجموعهٔ تست آفلاین (Fixture)

- `data/traffic_events.jsonl`: ۱۰۰ پیام، ۹۶ `event_id` متمایز، ۴ جفت تکراری (خطوط 1 و 2، 5 و 16، 25 و 67، 37 و 49)، هر ۲۲ منطقه.
- طبق قواعد این سند **۱۱ رکورد نامعتبر** دارد: خطوط 3، 29، 35، 46، 52، 53، 66، 77، 80، 87، 97. (خطوط 35 و 66 دارای `street_name = __INVALID_STREET_NAME__` هستند.)
- خروجی مورد انتظار بعد از Pipeline: ۱۱ رکورد در `rejected`، و **۸۵ ردیف** در `traffic_events` (۸۹ رکورد معتبر منهای ۴ نسخهٔ تکراری).
- `make test-fixture`: همین را بدون Kafka و Spark با `tests/reference_validator.py` حساب می‌کند.
- `make sim-replay`: فایل را به Kafka می‌فرستد. `event_time` به‌طور پیش‌فرض طوری جابه‌جا می‌شود که تازه‌ترین رویداد «الان» باشد (وگرنه رویدادهای قدیمی از Watermark عقب می‌افتند)، و تکراری‌ها یکسان می‌مانند.
