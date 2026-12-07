# قرارداد داده UrbanFlow (Schema Contract) - نسخهٔ ۲٫۱

> این سند مرجع نهایی نام فیلدها، نوع داده‌ها، بازه‌ها و قواعد اعتبارسنجی است. هر تغییری باید اول اینجا ثبت و بعد در Simulator، Spark، ClickHouse و Grafana اعمال شود.

## ۱. محدوده و مبنای قرارداد

پروژه از داده‌های جغرافیایی تهران برای مرجع خیابان‌ها و از شبیه‌ساز Python برای تولید رویدادهای ترافیکی استفاده می‌کند.

- محدوده شامل **۲۲ منطقهٔ شهرداری تهران** است.
- به هر خیابان یک `street_id` عددی و یکتا اختصاص دارد (شماره‌گذاری از ۱).
- اگر یک خیابان از چند منطقه عبور کند، `street_id` آن در همهٔ مناطق یکسان است.
- فایل مرجع: `data/Tehran_Streets_By_District.csv` (UTF-8 بدون BOM).

## ۲. رویداد ترافیکی (JSON ارسالی به Kafka)

| فیلد | نوع | واحد | قاعده / بازهٔ معتبر | معنا |
|---|---|---|---|---|
| `event_id` | string | - | غیرخالی؛ دقیقاً قالب `evt_` + ۱۶ رقم hex (`^evt_[0-9a-f]{16}$`) | شناسهٔ یکتای رویداد و کلید حذف تکراری |
| `event_time` | string | UTC | ISO-8601 قابل تبدیل به Timestamp؛ مثل `2026-12-04T11:41:58Z` | زمان وقوع رویداد (Event Time) |
| `city` | string | - | غیرخالی (شبیه‌ساز `Tehran` می‌فرستد) | شهر |
| `region_id` | int | - | یکی از مناطق ۱ تا ۲۲ و موجود در مرجع | شناسهٔ منطقه |
| `region_name` | string | - | غیرخالی و متناظر با `region_id` | نام منطقه (مثل `منطقه 3`) |
| `street_id` | int | - | عدد مثبت و موجود در مرجع | شناسهٔ فیزیکی خیابان |
| `street_name` | string | - | غیرخالی و متناظر با `street_id` | نام خیابان |
| `vehicle_count` | int | **خودرو در یک بازهٔ نمونه‌برداری ۱۰ ثانیه‌ای** | 0 تا 2000 | تعداد خودروهای مشاهده‌شده |
| `average_speed` | double | km/h | 0 تا 200 | میانگین سرعت خودروها |
| `traffic_density` | double | بدون واحد | 0 تا 1 | شاخص تراکم؛ 0 خلوت و 1 تراکم کامل |
| `occupancy` | double | نسبت | 0 تا 1 | نسبت اشغال سطح یا ظرفیت مسیر |
| `weather` | string | - | یکی از `Sunny`، `Cloudy`، `Rainy`، `Snowy` | وضعیت آب‌وهوا |
| `temperature` | double | °C | -50 تا 60 | دمای هوا |
| `precipitation` | double | mm | 0 تا 200 | میزان بارش |

**بازهٔ نمونه‌برداری (تصمیم تیم):** هر حسگر هر **۱۰ ثانیه** یک رویداد می‌فرستد و `vehicle_count` تعداد خودرو در همان ۱۰ ثانیه است. به‌همین دلیل در یک پنجرهٔ ۱ دقیقه‌ای حدود ۶ رویداد از هر خیابان داریم و جمع، میانگین، بیشینه و تعداد در تجمیع معنا دارند و خودرو چندبار شمرده نمی‌شود.

### ۲٫۱. قواعد وابستگی فیلدها

- `region_id` و `region_name` یک زوج‌اند؛ نام باید متعلق به همان شناسه باشد.
- `street_id` و `street_name` یک زوج‌اند؛ نام باید متعلق به همان شناسه باشد.
- ترکیب `(street_id, region_id)` باید در جدول مرجع وجود داشته باشد.
- `weather`، `temperature` و `precipitation` باید از نظر آب‌وهوایی سازگار باشند:

| `weather` | شرط |
|---|---|
| `Sunny` | `precipitation = 0` |
| `Cloudy` | `precipitation < 1` |
| `Rainy` | `precipitation > 0` و `temperature > 0` |
| `Snowy` | `precipitation > 0` و `temperature <= 2` |

مثال ناسازگار: برف با دمای ۳۰ درجه، یا آفتابی با بارش ۱۵ میلی‌متر. سایر فیلدها مستقل بررسی می‌شوند.

### ۲٫۲. فیلدهای ضروری

نبودن یا نامعتبر بودن هر یک از فیلدهای زیر باعث رد رکورد می‌شود: `event_id`، `event_time`، `city`، `region_id`، `region_name`، `street_id`، `street_name`، `vehicle_count`، `average_speed`، `traffic_density`، `occupancy`، `weather`، `temperature`، `precipitation`.

### ۲٫۳. Fixture رسمی: `data/traffic_events.jsonl`

برای کار موازی و تست کیفیت داده بدون اجرای Simulator.

| ویژگی | مقدار |
|---|---|
| قالب | JSON Lines، UTF-8، هر خط یک پیام |
| تعداد خط | 100 |
| `event_id` متمایز | 96 (۴ جفت تکراری در خطوط 1 و 2، 5 و 16، 25 و 67، 37 و 49) |
| پوشش | هر ۲۲ منطقه؛ شهر `Tehran` |
| بازهٔ زمانی | `2026-12-04T11:32:56Z` تا `2026-12-04T11:43:38Z` |
| رکورد نامعتبر | **11 رکورد** (طبق قواعد این سند) |

| خط | خرابی |
|---|---|
| 3 | `vehicle_count = "not-a-number"` |
| 80 | `vehicle_count = -1` |
| 29 و 53 | `occupancy = -0.2` |
| 35 و 66 | `street_name = __INVALID_STREET_NAME__` |
| 46 | `event_id` با قالب `evt_<16 hex>` نمی‌خواند |
| 52 | `region_name = __INVALID_REGION_NAME__` |
| 87 | فیلد `region_name` وجود ندارد |
| 77 | `precipitation = 201.0` (و چون `Cloudy` است، ناسازگاری آب‌وهوا هم دارد) |
| 97 | `temperature = 70.0` |

**خروجی مورد انتظار Pipeline:** 11 رکورد در `rejected` و **85 ردیف** در `traffic_events` (89 رکورد معتبر منهای 4 نسخهٔ تکراری). این آمار فقط مربوط به همین فایل است و نرخ تولید در محیط اجرا نیست (بخش ۵).

### ۲٫۴. Fixture خیابان مشترک: `data/traffic_events_shared_street.jsonl`

خیابان `72` («12 متری») هم در منطقهٔ 1 و هم در منطقهٔ 6 هست. فایل ۴ خط دارد: یک رویداد معتبر برای هر منطقه، یک رویداد با منطقهٔ 2 (نام و شناسهٔ منطقه درست، ولی خیابان در آن منطقه نیست)، و یک تکراری. **مورد انتظار:** 1 رد (`street_not_in_region`) و 2 ردیف در `traffic_events`.

### ۲٫۵. ابزارهای تست

| دستور | کار |
|---|---|
| `make test-fixture` | نتیجهٔ مورد انتظار را بدون Kafka و Spark حساب می‌کند و Queryِ مقایسه را چاپ می‌کند |
| `make test-fixture FILE=data/traffic_events_shared_street.jsonl` | همان برای Fixture خیابان مشترک |
| `make sim-replay` / `make sim-replay FILE=...` | فایل را به Kafka می‌فرستد (`event_time` به‌طور پیش‌فرض به «الان» منتقل می‌شود تا از Watermark عقب نماند) |

## ۳. جدول مرجع خیابان‌ها (`dim_streets`)

### ۳٫۱. دانه‌بندی و کلیدها

هر سطر یک خیابان در یک منطقه است.

- `street_id` شناسهٔ فیزیکی خیابان است و در همهٔ مناطق ثابت می‌ماند.
- کلید یکتا **`(street_id, region_id)`** است؛ `street_id` به‌تنهایی کلید نیست.
- هر `street_id` یک `street_name` ثابت دارد، و هر `region_id` یک `region_name`.

### ۳٫۲. ستون‌ها

| فیلد | نوع | توضیح |
|---|---|---|
| `street_id` | int | شناسهٔ خیابان |
| `street_name` | string | نام خیابان |
| `region_id` | int | شناسهٔ منطقه، 1 تا 22 |
| `region_name` | string | نام منطقه |
| `free_flow_speed` | double | سرعت در شرایط خلوت، km/h |
| `road_capacity` | int | حداکثر خودرو در یک بازهٔ نمونه‌برداری ۱۰ ثانیه‌ای؛ بزرگ‌تر از صفر |

فایل CSV ستون‌ها را `district_id` و `district_name` می‌نامد؛ در ClickHouse و بقیهٔ Pipeline همان‌ها `region_id` و `region_name` هستند (`make load-dim` نگاشت را انجام می‌دهد).

### ۳٫۳. آمار فایل فعلی

| ویژگی | مقدار |
|---|---|
| تعداد ردیف | 35,864 |
| `street_id` یکتا | 22,496 (4,368 خیابان در بیش از یک منطقه) |
| `free_flow_speed` | از 10 تا 118.7 |
| `road_capacity` | از 40 تا 2000 |

## ۴. فیلدهای مشتق‌شده و غنی‌سازی

Spark بعد از اعتبارسنجی و اتصال به `dim_streets` این‌ها را اضافه می‌کند:

| فیلد | فرمول | توضیح |
|---|---|---|
| `free_flow_speed` | از `dim_streets` | km/h |
| `road_capacity` | از `dim_streets` | خودرو در ۱۰ ثانیه |
| `speed_drop` | `free_flow_speed - average_speed` | km/h |
| `congestion_ratio` | `vehicle_count / road_capacity` | نسبت به ظرفیت |
| `traffic_intensity` | `avg_vehicle_count / road_capacity` | در تجمیع ۱ دقیقه‌ای |

## ۵. قرارداد Kafka و رفتار تولید داده

| مورد | مقدار |
|---|---|
| Topic | `traffic-events` (۳ پارتیشن، Retention = ۲۴ ساعت) |
| کلید پیام | `street_id` به‌صورت string |
| مقدار پیام | JSON رویداد |
| حسگرها | به‌طور پیش‌فرض ۲۲۰ جفت `(street_id, region_id)` (۱۰ تا از هر منطقه)، هر کدام هر **۱۰ ثانیه** یک رویداد؛ حدود ۲۲ رویداد در ثانیه. با `--sensors` و `--interval` قابل تغییر است |
| نرخ خرابی | میانگین **۵٪** رکوردها |
| رکورد تکراری | پیش‌فرض پیاده‌سازی: ۳٪ (همان پیام دوباره) |
| رویداد دیررس | پیش‌فرض پیاده‌سازی: ۲٪؛ ۳۰ تا ۹۰ ثانیه قدیمی‌تر، ولی معتبر |

تکراری و دیررسیده جدا از ۵٪ خرابی هستند. ۳٪ و ۲٪ تنظیم پیش‌فرض پیاده‌سازی‌اند (قرارداد اولیه نرخ مستقلی نداده بود) و با `--dup-rate` و `--late-rate` عوض می‌شوند.

### ۵٫۱. قواعد تولید داده خراب

رکورد خراب است اگر یک یا چند فیلدش نامعتبر باشد؛ خرابی‌ها با بخش ۲٫۱ سازگارند:

- خرابی زوج منطقه، زوج خیابان یا سه‌گانهٔ آب‌وهوا طوری ساخته می‌شود که زوج/سه‌گانه نامعتبر شود.
- هر خرابی در بقیهٔ فیلدها مستقل است.
- کاتالوگ ۲۶ نوع خرابی شبیه‌ساز: `event_id` نال یا با قالب غلط، فیلد ضروری حذف‌شده، زمان نامعتبر، شهر خالی، نام منطقه ناهمخوان/نال، منطقهٔ ناموجود، نام خیابان ناهمخوان، خیابان ناموجود یا نال، خیابان خارج از منطقه، تعداد منفی یا بزرگ‌تر از 2000، سرعت خارج از بازه یا غیرعددی، تراکم یا occupancy خارج از بازه، آب‌وهوای نامعتبر، دما یا بارش غیرمنطقی، برف با دمای بالا، آفتابی با بارش، بارانی بدون بارش، ابری با بارش سنگین، و JSON ناقص.

## ۶. اعتبارسنجی و حذف تکراری در Spark

### ۶٫۱. کدهای رد (`reject_reason`)

یک رکورد می‌تواند چند دلیل داشته باشد (جداشده با کاما). JSON غیرقابل Parse هم با چند دلیل (از جمله `null_event_id`) رد می‌شود.

| کد | معنا |
|---|---|
| `null_event_id` | `event_id` خالی |
| `bad_event_id_format` | `event_id` با `evt_<16 hex>` نمی‌خواند |
| `bad_event_time` | زمان قابل تبدیل نیست |
| `missing_city` | `city` خالی |
| `bad_region_id` | `region_id` خالی یا ناموجود (غیر از 1 تا 22) |
| `bad_region_name` | `region_name` خالی یا نامتناسب با `region_id` |
| `bad_street_id` | `street_id` خالی یا ناموجود |
| `bad_street_name` | `street_name` خالی یا نامتناسب با `street_id` |
| `street_not_in_region` | جفت `(street_id, region_id)` در مرجع نیست |
| `bad_vehicle_count` | خالی، غیرعددی یا خارج از 0 تا 2000 |
| `bad_average_speed` | خالی، غیرعددی یا خارج از 0 تا 200 |
| `bad_traffic_density` / `bad_occupancy` | خالی، غیرعددی یا خارج از 0 تا 1 |
| `bad_weather` | مقدار خارج از چهار حالت مجاز |
| `bad_temperature` / `bad_precipitation` | خالی، غیرعددی یا خارج بازه |
| `weather_inconsistent` | تناقض بین `weather`، `temperature` و `precipitation` |

رکورد نامعتبر وارد جدول‌های تحلیلی نمی‌شود؛ Payload و دلیل رد در `rejected/invalid_events` ذخیره می‌شود.

### ۶٫۲. حذف تکراری و Watermark

- کلید: `event_id` و `event_ts`؛ Watermark دو دقیقه.
- تکراری‌ها `event_id` و `event_time` یکسان دارند.
- رویداد دیررس داخل Watermark پردازش می‌شود؛ بیرون از آن ممکن است از وضعیت حذف شده باشد.

## ۷. تجمیع یک‌دقیقه‌ای

کلید: `(window_start, street_id, region_id)`.

| شاخص | فرمول |
|---|---|
| `vehicle_count_sum` | `sum(vehicle_count)` |
| `avg_vehicle_count` | `avg(vehicle_count)` |
| `avg_speed` | `avg(average_speed)` |
| `avg_density` / `max_density` | `avg` / `max` از `traffic_density` |
| `event_count` | `count(*)` (معمولاً ۶؛ ۵ وقتی یک رویداد رد شده باشد) |
| `speed_drop` | `free_flow_speed - avg_speed` |
| `traffic_intensity` | `avg_vehicle_count / road_capacity` |

تجمیع در حالت `append` است؛ هر پنجره بعد از بسته‌شدن Watermark (حدود ۳ دقیقه) یک‌بار نوشته می‌شود. برای نمایش لحظه‌ای از `traffic_events` استفاده کنید.

## ۸. قرارداد ذخیره‌سازی

### ۸٫۱. نام‌گذاری

| مورد | نام |
|---|---|
| ClickHouse Database | `urbanflow` |
| جدول‌ها | `dim_streets`، `traffic_events`، `traffic_aggregates_1min`، `pipeline_rejects` |

### ۸٫۲. مسیرهای HDFS

```text
/urbanflow/
├── bronze/
│   └── traffic_events/
│       └── event_date=YYYY-MM-DD/
│           └── hour=HH/
├── rejected/
│   └── invalid_events/
│       └── event_date=YYYY-MM-DD/
└── checkpoints/
    ├── hdfs_raw/
    ├── hdfs_rejected/
    ├── clickhouse_events/
    └── clickhouse_aggregates/
```

در Bronze، Payload خام کنار Metadata کافکا (`topic`، `kafka_partition`، `kafka_offset`، `kafka_timestamp`) نگهداری می‌شود. پارتیشن بر اساس زمان Kafka است (چون Payload هنوز Parse نشده). هر batch یک فایل می‌نویسد.

### ۸٫۳. کلیدهای ClickHouse (خیابان‌های چندمنطقه‌ای)

| جدول | `ORDER BY` |
|---|---|
| `dim_streets` | `(street_id, region_id)` |
| `traffic_events` | `(street_id, region_id, event_time, event_id)` |
| `traffic_aggregates_1min` | `(street_id, region_id, window_start)` |

Queryهای Grafana هنگام تفکیک منطقه‌ای از `region_id` استفاده می‌کنند و روی جدول‌های `ReplacingMergeTree` از `FINAL`.

### ۸٫۴. شمارندهٔ ردها (`pipeline_rejects`)

ردیف `reason = '__records__'` تعداد **رکوردهای** ردشده است؛ بقیهٔ ردیف‌ها تعداد دلیل‌ها (یک رکورد ممکن است چند دلیل داشته باشد).

## ۹. تصمیم‌های فنی Pipeline

- Spark فیلدهای JSON را ابتدا string می‌خواند و بعد Cast می‌کند تا مقدار خراب (`"fast"`) کل رکورد را null نکند و دلیل رد قابل ثبت باشد.
- داده خام پیش از Parse در Bronze ذخیره می‌شود.
- نوشتن در ClickHouse با HTTP و `foreachBatch` است (at-least-once)؛ `ReplacingMergeTree` تکراری احتمالی را حذف می‌کند.
- زمان رویدادهای شبیه‌ساز از ساعت دیواری می‌آید، پس بعد از sleep لپ‌تاپ عقب نمی‌ماند. `--start` و `--speedup` و `--until-now` برای ساخت تاریخچه‌اند.
- نسخه‌ها: Spark 3.5.1، `spark-sql-kafka-0-10_2.12:3.5.1`، Kafka 3.8.0، ClickHouse 24.8، Grafana 11.6.0، Hadoop 3.2.1.

## ۱۰. وضعیت پیاده‌سازی

آخرین به‌روزرسانی وضعیت: 7 دسامبر 2026.

| مورد | وضعیت |
|---|---|
| مرجع واقعی خیابان‌ها (۳۵٬۸۶۴ ردیف) به‌جای ۳۰ خیابان نمونه | انجام شد |
| Simulator از مرجع می‌خواند؛ نرخ خرابی ۵٪ | انجام شد |
| Join و تجمیع بر اساس `(street_id, region_id)` | انجام شد |
| کلیدهای ClickHouse برای خیابان مشترک | انجام شد |
| کنترل قالب `event_id`، تطابق نام‌ها، جفت خیابان-منطقه و سازگاری آب‌وهوا | انجام شد (بخش ۱۰٫۱) |
| `region_name` از مرجع (نه ساختن `District N`) | انجام شد |
| مصرف Fixture (`make sim-replay`، `make test-fixture`) | انجام شد |
| اجرای Fixture اصلی روی Pipeline زنده | **انجام و تأیید شد** (بخش ۱۰٫۱) |
| تست خیابان مشترک روی Pipeline زنده | **انجام و تأیید شد** (بخش ۱۰٫۱) |
| اسکریپت‌های DataGen / استخراج OSM | **باز**: در مخزن نیست؛ فقط خروجی CSV هست. اگر اسکریپت‌ها موجودند باید کنار `data/` اضافه شوند، وگرنه در گزارش تحویل منبع CSV توضیح داده شود |

### ۱۰٫۱. نتیجهٔ تست روی Pipeline زنده

هر دو Fixture با `make sim-replay` به Kafka ارسال و بعد از پردازش Spark با ClickHouse مقایسه شدند (شبیه‌ساز زنده هنگام آزمون خاموش بود و مقایسه بر اساس `event_id` است).

| Fixture | پیام ارسالی | ردیف‌های `traffic_events` | رکوردهای ردشده (`__records__`) | نتیجه |
|---|---|---|---|---|
| `traffic_events.jsonl` | 100 | مورد انتظار 85، **واقعی 85** | مورد انتظار +11، **واقعی +11** | موفق |
| `traffic_events_shared_street.jsonl` | 4 | مورد انتظار 2، **واقعی 2** | مورد انتظار +1، **واقعی +1** | موفق |

- در Fixture اصلی، دلیل `bad_event_id_format` دقیقاً یک بار ثبت شد (خط 46 که پیش از افزودن این قاعده رد نمی‌شد).
- در Fixture خیابان مشترک، خیابان `72` («12 متری») یک ردیف در منطقهٔ 1 و یک ردیف در منطقهٔ 6 دارد، و رکورد منطقهٔ 2 با دلیل `street_not_in_region` رد شد. تکراری هم حذف شد.
- جدول دلیل‌ها (`pipeline_rejects`) تعداد **دلیل‌ها** را می‌شمارد، نه رکوردها؛ برای تعداد رکوردها از ردیف `__records__` استفاده کنید.

## ۱۱. اصل هماهنگی تیم

1. `docs/schema.md` مرجع نهایی است و هیچ‌کس نام یا نوع فیلد را مستقل در کد عوض نمی‌کند.
2. هر تغییر ابتدا اینجا ثبت و بعد در Simulator، Spark، ClickHouse و Grafana اعمال می‌شود.
3. فایل مرجع خیابان‌ها از DataGen می‌آید؛ فهرست ثابت نباید مرجع نهایی باشد.
4. برای خیابان چندمنطقه‌ای، `street_id` شناسهٔ خیابان و `(street_id, region_id)` شناسهٔ رابطهٔ خیابان-منطقه است.
5. Fixtureها برای شناخت ساختار پیام و تست توسعه‌اند، نه داده زنده یا خروجی کامل DataGen.
6. بازهٔ نمونه‌برداری (۱۰ ثانیه) بخشی از قرارداد است؛ تغییرش یعنی تغییر معنای `vehicle_count` و `road_capacity` و باید اینجا ثبت شود.