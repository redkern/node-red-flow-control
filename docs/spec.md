# ТЗ: @redkern/node-red-flow-control

> Джерело: Claude Doc "ТЗ: @redkern/node-red-flow-control" (https://claude.ai/artifact/8rV6ZmB1wYHTdtsoDY5sYy), стан на 2026-11-23. Цей файл читає `check-req-ids`; позначки `[CI]`, `[рев'ю]` додані для вимог без тесту. Рішення реалізації і відступи в розділі 11.

`@redkern/node-red-flow-control` дає контроль потоку, спільний для всіх подів через Redis: idempotency, rate limit і frequency cap, семафор, retry з DLQ і лічильник потоку. Замінює core `delay` у режимі rate limit, function-ноди з context і `setTimeout`-ретраї, які на HPA працюють на кожному поді окремо.

## 1. Мета і проблеми, які ТЗ закриває

Усі наявні в каталозі Node-RED ноди обмеження потоку (deduplicate, throttle, ratelimit, semaphore, queue-gate, retry) тримають стан у пам'яті процесу. На воркерах з HPA це ламається: ліміт множиться на кількість подів, дубль з іншого пода проходить, ретрай губиться при рестарті. Палітра тримає весь стан у Redis і змінює його лише атомарними Lua-скриптами модуля `coord` kit (KIT-CRD).

| № | Проблема | Вимога |
|---|---|---|
| P1 | `delay` у режимі rate limit і function-ліміти рахують на кожному поді окремо: 10 msg/s на 3 подах дають 30, і число змінюється з кожним кроком HPA | FLC-LIM-1..3 |
| P2 | Kafka at-least-once і ребаланс груп доставляють ту саму подію двічі, іноді на різні поди: подвійний бонус, подвійний пуш | FLC-DUP-* |
| P3 | Frequency cap комунікацій ("не більше 3 на райдера за добу") розкиданий по function-нодах і context, його не видно і не перевірити на рев'ю | FLC-LIM-4, FLC-LIM-5 |
| P4 | Паралельні запити до Snowflake і крихких API не обмежені на рівні кластера | FLC-SEM-* |
| P5 | Ретраї через `setTimeout` або `delay` губляться при рестарті, DLQ немає | FLC-RTY-* |
| P6 | Швидкість потоку видно лише по поду, алерт на "більше 8k за хвилину" рахувати нічим | FLC-MTR-* |
| P7 | Поведінка при недоступному Redis ніде не визначена | FLC-CFG-4 |

Rate limit і msg rate раніше планувалися у scheduler; вони про потік повідомлень, а не про розклад, тож живуть лише тут, а scheduler їх не має.

## 2. Неймінг і типи нод

| Що | Значення |
|---|---|
| npm / GitHub | `@redkern/node-red-flow-control` / `redkern/node-red-flow-control` |
| Домен / префікс вимог | `flowctl` / `FLC` (таблиця доменів kit) |
| Префікс типів / категорія | `redkern-flowctl-` / `redkern flow-control` |
| Внутрішній порт | 9556 |
| Env | `REDKERN_FLOWCTL_ENABLED`, `REDKERN_FLOWCTL_INTERNAL_PORT` |
| Логи | `[redkern:flowctl]` |
| Колір і мотив | `#B9DC8E`, лаймовий; лійка (стандарт kit, розділ 8.1) |

| Тип | Знак дії | Входи / виходи | Роль |
|---|---|---|---|
| `redkern-flowctl-config` | немає | конфіг-нода | Redis (модуль `redis` kit, роль `shared`), префікс ключів, дефолтна політика без Redis |
| `redkern-flowctl-dedupe` | `neq` | 1 / 2: `new`, `duplicate` | claim ключа idempotency |
| `redkern-flowctl-commit` | `check` | 1 / 0 | переводить claim у `done` або знімає його |
| `redkern-flowctl-limit` | `throttle` | 1 / 2: `allowed`, `limited` | rate limit і frequency cap, глобальний або per-key |
| `redkern-flowctl-acquire` | `sema` | 1 / 2: `acquired`, `timeout` | бере слот семафора |
| `redkern-flowctl-release` | `release` | 1 / 1 | повертає слот |
| `redkern-flowctl-retry` | `claim` | 1 / 2: `retry`, `dlq` | повтор з backoff, що переживає рестарт |
| `redkern-flowctl-meter` | `bars` | 1 / 2: `report`, `msg` | швидкість потоку за вікно на всі поди |

Контракт msg: палітра пише лише в `msg.redkern.flowctl` (стандарт kit) і не чіпає `msg.payload`: `dedupe = { key, token, state, reason }`, `limit = { name, key, allowed, remaining, retryAfterMs }`, `lease = { name, token, fence, expiresAt }`, `retry = { attempt, maxAttempts, nextAt, errors[] }`, `degraded: true`, якщо рішення ухвалене без Redis (FLC-CFG-4).

## 3. Конфіг-нода, ключі і Redis

- FLC-CFG-1. `redkern-flowctl-config` створює клієнт через `createRedisClient` kit з роллю `shared` (KIT-RDS-1..3); `ioredis` передає палітра. Пароль лише в credentials або як `secret://` у Vault.
- FLC-CFG-2. Ключі: `redkern:flc:{<name>}:<kind>:<key>`. `name` це ім'я лімітера в ноді (дефолт ID ноди) у hash tag, тож усі ключі одного лімітера в одному слоті Redis Cluster. Однакове `name` у двох нодах свідомо ділить стан (ліміт на два таби).
- FLC-CFG-3. Ключ сутності береться з TypedInput: шлях `msg`, рядок або шаблон `rider:{{payload.riderId}}` (лише крапкові шляхи, без JSONata). Ключ довший за 200 байтів хешується SHA-1; порожній ключ це помилка `FLC_KEY_EMPTY` у catch.
- FLC-CFG-4. Redis недоступний або команда довша за `commandTimeoutMs` (дефолт 250 мс): політика ноди `onRedisDown` вирішує, що робити. `fail-closed` (дефолт для dedupe, acquire, retry): msg у catch з `FLC_REDIS_DOWN`, червоне кільце. `fail-open` (дефолт для limit і meter): msg проходить на перший вихід з `degraded: true`, жовте кільце. Політика задається лише в ноді, не з msg.
- FLC-CFG-5. Усі зміни стану роблять скрипти `coord` kit через `defineScripts` (KIT-RDS-7, KIT-CRD-1); час береться з `TIME` Redis усередині скрипта, тож розбіжність годинників подів на рішення не впливає. Одне рішення для msg це один `EVALSHA`.
- FLC-CFG-6. Спільний Redis має `volatile-lru`, а ключі dedupe і limit живуть з TTL, тож можуть бути витіснені під тиском пам'яті. Витіснений ключ dedupe це пропущений дубль, тому README радить окремий Redis з `noeviction` для грошових операцій, а дашборд показує `evicted_keys` інстансу поруч із метриками палітри. `[рев'ю]`

## 4. Dedupe: claim і commit

- FLC-DUP-1. `redkern-flowctl-dedupe` бере ключ з msg (FLC-CFG-3) і має два режими. `simple`: `SET NX PX doneTtl`, перший раз на `new`, решта на `duplicate`. `claim` (дефолт): ключ проходить стани `pending` → `done`.
- FLC-DUP-2. У режимі `claim` один скрипт (KIT-CRD-4): ключа немає → запис `pending` з токеном `<instanceId>:<msgid>` і TTL `pendingTtl` (дефолт 60 с), msg на `new`; `pending` → `duplicate` з `reason: in-flight`; `done` → `duplicate` з `reason: done` і `firstSeenAt`.
- FLC-DUP-3. `redkern-flowctl-commit` з дією `done` переводить ключ у `done` з TTL `doneTtl` (дефолт 24 год) через CAS за токеном; з дією `release` видаляє ключ, щоб redelivery обробив подію знову. Commit з `release` ставлять після catch.
- FLC-DUP-4. Токен не збігся (pending застарів, інший под забрав ключ): commit нічого не змінює, пише warning і рахує `result="conflict"`. Це означає, що обробка була довша за `pendingTtl`, і подія могла пройти двічі.
- FLC-DUP-5. Гарантія чесна: палітра дає "один раз у штатному режимі", а не exactly-once. Под впав після claim і до commit → через `pendingTtl` наступна доставка обробиться знову. README вимагає `pendingTtl` більший за максимальний час обробки.
- FLC-DUP-6. Редактор попереджає, коли dedupe у режимі `claim` не має commit-ноди з тим самим `name` на табі, і коли `pendingTtl` не менший за `doneTtl`.

## 5. Rate limit і frequency cap

- FLC-LIM-1. `redkern-flowctl-limit` спільний для всіх подів. Алгоритм `gcra` (дефолт, KIT-CRD-2): швидкість N за період (с, хв, год, доба) і `burst`, один ключ на лімітер і сутність, рівномірний потік; за будь-який проміжок T проходить не більше `rate × T + burst` msg. Дефолт `burst` автоматичний: `1 + ceil(50 мс / крок)`, тобто запас на 50 мс джитера надходження (2 при 10/с, 26 при 500/с), а для кроку від 1 с це 1. Число в полі перевизначає авто. Для жорсткої стелі провайдера ("ніколи більше N за T") README веде на `window`. Алгоритм `window` (KIT-CRD-3): ковзне вікно "не більше N за останні T" на sorted set, для N до 1000.
- FLC-LIM-2. Область: ключ з msg (per-key, наприклад райдер) або константа (глобальний ліміт на провайдера). Вартість msg `cost` з ноди або з числового поля msg, дефолт 1.
- FLC-LIM-3. При перевищенні нода робить одне з трьох: `drop` (дефолт, msg на `limited` з `retryAfterMs`), `delay` (тримає msg у пам'яті пода до дозволеного слота, але не довше `maxWaitMs`, дефолт 5 с, і не більше `maxHeld`, дефолт 1000) або `error` (catch з `FLC_LIMITED`). При закритті ноди утримані msg йдуть на `limited` з `reason: shutdown`, а не зникають; для довших затримок README веде на `@redkern/node-red-jobs`.
- FLC-LIM-4. Frequency cap: нода з `window` приймає до 4 вікон одночасно ("1 за 4 год і 3 за 24 год"); усі вікна перевіряються і списуються в одному скрипті, тож часткового списання не буває. `retryAfterMs` це час до звільнення найстарішого запису в найтіснішому вікні.
- FLC-LIM-5. Ліміти задаються лише в конфігу ноди і змінюються деплоєм (SOX), перевизначення з msg немає. Опція `consume: false` лише перевіряє ліміт без списання (наприклад, перед дорогим запитом), а окрема нода з `consume: true` списує після успіху.
- FLC-LIM-6. Gateway має власний ліміт на вихідні API; після kit 1.2.0 обидва пакети беруть GCRA з `coord`, тож алгоритм один, а сліди ліміту в різних ключах. `[рев'ю]`

## 6. Семафор

- FLC-SEM-1. `redkern-flowctl-acquire` бере слот семафора `name` з `max` слотів на весь кластер (KIT-CRD-5): sorted set власників зі score `expiresAt`, застарілі записи прибираються в тому самому скрипті. Lease має `leaseMs` (дефолт 60 с) і fencing token з `INCR`, що лягає в `msg.redkern.flowctl.lease.fence`. Mutex це `max: 1`.
- FLC-SEM-2. Немає вільного слота: з `waitMs: 0` (дефолт) msg одразу на `timeout`; інакше нода повторює спробу з `backoff` kit (KIT-RES-1, full jitter) до `waitMs`. Черга очікування локальна і обмежена `maxWaiting` (дефолт 100), переповнення дає `timeout` з `reason: queue_full`. Справедливості між подами немає, README це каже.
- FLC-SEM-3. Поки msg тримає lease, палітра подовжує його кожні `leaseMs/3` CAS-ом за токеном, але не довше за `maxHoldMs` (дефолт 15 хв). Після цього lease доживає TTL, а лог пише warning з ID msg.
- FLC-SEM-4. `redkern-flowctl-release` знімає lease за токеном з msg і пропускає msg далі. Lease уже застарів → метрика `lost_lease` і warning; lease у msg немає → warning без помилки. Release ставлять і після catch.
- FLC-SEM-5. При закритті ноди або зупинці пода подовження припиняються, і лези цього пода звільняються не пізніше за `leaseMs`. Редактор попереджає, коли acquire не має release з тим самим `name` на табі.

## 7. Retry і DLQ

- FLC-RTY-1. `redkern-flowctl-retry` приймає msg після невдачі (з catch або виходу помилки), збільшує `attempt` і до `maxAttempts` (дефолт 5) планує повтор через `backoff` kit: exponential, full jitter, `initial` 2 с, `max` 60 с. Після останньої спроби msg йде на `dlq`.
- FLC-RTY-2. Затримка живе в черзі відкладених задач kit (KIT-CRD-6), а не в `setTimeout`, тож переживає рестарт і scale-down. msg серіалізується в JSON (Buffer у base64), `req`, `res` і функції відкидаються з warning; msg більший за `maxMsgBytes` (дефолт 256 KB) йде одразу на `dlq` з `reason: too_large`.
- FLC-RTY-3. Повтор забирає будь-який под з цією нодою атомарним claim із visibility timeout, лідера немає. Вихід `retry` підключають назад до ноди, що впала; ack робиться після `send`, тож гарантія at-least-once.
- FLC-RTY-4. Класифікація: `retryOn` це перелік кодів помилок і HTTP-статусів (дефолт: таймаути, `ECONNRESET`, `ECONNREFUSED`, 429, 5xx) з `msg.error.code` і `msg.statusCode`. Решта одразу на `dlq` з `reason: not_retryable`.
- FLC-RTY-5. `Retry-After` із заголовків або `msg.redkern.flowctl.limit.retryAfterMs` має пріоритет над backoff, але не більше `max`.
- FLC-RTY-6. DLQ це звичайний вихід: флоу вирішує, куди писати (Redis Stream через redis-палітру, Kafka-топік). Палітра не пише в чужі системи сама, бо жодна палітра не залежить від іншої. msg несе історію останніх 5 помилок: `attempt`, `at`, `code`, `message`.
- FLC-RTY-7. Контекст trace (KIT-TRC) зберігається між спробами, тож усі повтори видно в одному trace.

## 8. Msg rate

- FLC-MTR-1. `redkern-flowctl-meter` рахує rolling window від 1 с до 1 год на всі поди: кожен под агрегує локально і раз на 1 с одним атомарним Redis script записує batch та, якщо виграв спільний звітний слот, читає вікно. Вікна й слоти рахуються за часом Redis; історія buckets обмежена довжиною вікна і grace slots.
- FLC-MTR-2. Вихід `msg` пропускає кожне msg без змін і без затримки. Вихід `report` оновлюється раз на секунду лише на одному поді; звіт відстає приблизно на 2 с, щоб інші поди встигли передати локальні batches. За замовчуванням це `{ count, ratePerSec, window, from, to, groups }`; сумісний режим `msg-speed` видає числовий `payload` і поля `frequency`, `interval`, `intervalAndFrequency`, а в topic-dependent режимі — вихідний `topic`.
- FLC-MTR-3. Опційне групування за `msg.topic` або налаштованим ключем: звіт містить топ-20 груп, решта складається в `other`, щоб не роздувати Redis і метрики. Контрольні повідомлення `msg.speed_reset`, `msg.speed_pause` і `msg.speed_resume` керують станом кластерно; `msg.topic` обмежує control одним topic, без `topic` дія глобальна.
- FLC-MTR-4. Статус ноди показує останнє вікно кластера: `5.4k / 1 min · all pods`. Redis недоступний → нода рахує лише свій под і позначає звіт `degraded: true` (fail-open, FLC-CFG-4).

## 9. Редактор, сайдбар, керування, метрики

- FLC-UI-1. Підпис ноди за замовчуванням описує правило людською мовою з каталогу повідомлень (en-US і uk): `3 / rider / 24h`, `snowflake · 3`, `push · 5x exp`. Діалоги на стандартних віджетах Node-RED і TypedInput.
- FLC-UI-2. Перевірки до деплою: claim без commit, acquire без release з тим самим `name` на табі, `pendingTtl` не менший за `doneTtl`, вікно довше за 30 днів, `leaseMs` менший за 1 с, дві ноди різних видів з одним `name`. Попередження видно в діалозі і як трикутник на ноді.
- FLC-UI-3. Сайдбар `fa-filter` "flow control": усі лімітери інстансу з правилом, заповненням і лічильниками з усіх подів (оновлення раз на 5 с), клік веде до ноди. "Inspect key" показує стан одного ключа: стан dedupe, залишок ліміту, власників семафора.
- FLC-UI-5. Перехід як у `link call`: діалог кожної ноди показує пов'язані ноди (пара за `limiter`, commit або release без `limiter` пов'язані з нодами свого таба; ноди того самого типу з тим самим `limiter` мають спільний стан) з кнопкою переходу, яка зберігає діалог і відкриває ноду на її табі. На самій ноді, як порт у `link call`, є значок-посилання (`RED.view.annotations`, лише коли є пов'язані ноди): одна пов'язана нода, клік одразу переходить; кілька, клік відкриває меню з ними. Той самий значок стоїть на core `link call` зі статичною ціллю (клік відкриває цільовий `link in`, з динамічною ціллю значка немає) і на core `link in`, який хтось викликає: на значку число вхідних (від 2), клік відкриває меню `флоу | нода` всіх `link call` зі статичною ціллю і `link out` (режим link), що ведуть у нього, спершу поточний таб, далі за назвою табу, таби розділені; один вхід, клік одразу переходить. Dynamic `link call` у списку немає, ціль відома лише з msg. Так само `link out` у режимі link: одна ціль, клік переходить; кілька, число на значку і меню `флоу | нода`; режим return значка не має, бо повертає до того, хто викликав. Core-ноди отримують значок, бо палітра підвантажується в редактор разом з ними. Значок лише навігація, флоу не змінює, тому це не кнопка в сенсі FLC-UI-4. Дія редактора `redkern-flowctl:reveal-linked` (гарячу клавішу призначають у Keyboard) переходить від виділеної ноди до пов'язаної, повторний виклик на цілі веде до наступної, після останньої повертає до ноди, з якої почали. Віртуальних дротів на полотні немає: Node-RED малює їх лише для core link-нод.
- FLC-UI-4. Статуси за стандартом kit: `new 139/s · dup 0.4%`, `allowed 98% · capped 1.1k/h`, `2/3 leases · waiting 1`, `delayed 46 · next 8 s`, `Redis down · fail-closed`. Кнопок на нодах немає (значок-посилання FLC-UI-5 лише навігація).
- FLC-CTL-1. Роути на `httpAdmin` через `createRouteRegistry` (KIT-HTTP-1): `GET /redkern/flowctl/limiters` і `GET .../key` з правом `redkern.flowctl.read`; `POST .../reset-key` і `POST .../release-lease` з правом `redkern.flowctl.write`. Кожна ручна дія пише аудиторський рядок (хто, що, коли).
- FLC-CTL-2. `REDKERN_FLOWCTL_ENABLED=false` (KIT-CFG-7) не перетворює ноди на прозорі: msg йде в catch з `FLC_DISABLED`, бо мовчки вимкнений dedupe дав би дублі.
- FLC-MET-1. Реєстр через `kit.init({ metrics })`, з prometheus-палітрою в її `/metrics`, без неї на порту 9556 з токеном `metrics`: `redkern_flowctl_dedupe_total{node, result}`, `redkern_flowctl_commit_total{node, result}`, `redkern_flowctl_limit_total{node, result}`, `redkern_flowctl_limit_delay_seconds{node}`, `redkern_flowctl_semaphore_in_use{node}`, `redkern_flowctl_semaphore_wait_seconds{node}`, `redkern_flowctl_semaphore_lost_lease_total{node}`, `redkern_flowctl_retry_total{node, result}`, `redkern_flowctl_retry_pending{node}`, `redkern_flowctl_meter_rate{node}`, `redkern_flowctl_redis_errors_total{node}`. Ключ сутності ніколи не стає лейблом.
- FLC-MET-2. `observability/` містить Grafana-дашборд і `PrometheusRule`: ріст DLQ, ріст `retry_pending` 15 хв, семафор заповнений на 100% 5 хв, будь-який `redis_down`, `commit` з `conflict`. `[рев'ю]`

## 10. Нефункціональні вимоги, приймання, етапи

- FLC-NFR-1. Node.js >= 22, Node-RED >= 4.1.0 < 6.0.0; kit `^1.3.0` (модулі `init`/`bind`, `naming`, `config`, `http`, `resilience`, `async`, `logging`, `lifecycle`, `redis`, `coord`, `metrics`, `trace`); `ioredis` передає палітра (KIT-RDS-1), інших залежностей немає. `[CI]`
- FLC-NFR-2. Dedupe, limit і acquire додають один запит до Redis на msg; 1000 msg/s на кожен із щонайменше трьох незалежних runtime instances (процесів або контейнерів) на спільному Redis у тій самій AZ мають p99 затримки рішення Redis не більше 25 мс протягом щонайменше 10 хвилин (вимір від клієнта до завершення відповіді). Для acquire окремо вимірюються acquire і release. Meter робить не більше одного запиту на секунду на ноду на runtime instance. Kubernetes не потрібен; локальний тест прямого kit API не замінює перевірку кількох runtime instances. `[рев'ю]`
- FLC-NFR-3. Репо за стандартом kit: `docs/spec.md`, `check-req-ids`, `check-pack`, `check-editor`; фейк `coord` в пам'яті з віртуальним годинником у subpath `testing` (KIT-TEST-1, KIT-CRD-9), тож флоу з цими нодами тестуються в CI без Redis. `[CI]`
- FLC-NR-1. Пакет відповідає всім правилам Node-RED Creating Nodes за переліком KIT-NR-1..17 стандарту kit (розділ 8.2): `npx node-red-dev validate` у CI без помилок, кнопок на нодах немає, після 1.0.0 пакет додано у Flow Library. `[CI]`

**Критерії приймання**

- Щонайменше 3 незалежні runtime instances, глобальний ліміт 10/с з авто-`burst`, навантаження 1000 msg/s 10 хв: сумарно проходить 6000 msg ±1%, зокрема під час одночасної роботи instances на спільному Redis. Kubernetes scale-out перевіряється окремо, якщо він є частиною цільового розгортання.
- Одна й та сама подія приходить на два runtime instances в межах 1 с: рівно один `new`; один instance зупинено між claim і commit: після `pendingTtl` наступна доставка обробляється один раз.
- Frequency cap 3 за 24 год: четверте msg для райдера йде на `limited` з `retryAfterMs` до звільнення найстаршого; інший райдер не зачеплений.
- Семафор на 3 слоти, 30 одночасних запитів із 3 runtime instances: ніколи більше 3 в роботі (перевірка за fencing token).
- Retry: рестарт пода під час backoff не губить msg; після 5 спроб msg на `dlq` з історією 5 помилок; 400 йде на `dlq` одразу.
- Redis зупинений: dedupe шле в catch з `FLC_REDIS_DOWN`, limit пропускає з `degraded: true`, статуси показують причину, після повернення Redis робота відновлюється без редеплою.
- Meter на 3 runtime instances по 100 msg/s: один звіт на вікно з ~300/s.

| Версія | Обсяг |
|---|---|
| 1.0.0-alpha.1 | config, dedupe з claim і commit, limit `gcra` глобальний і per-key, базові метрики |
| 1.0.0-alpha.2 | `window` і frequency cap, режим `delay`, семафор |
| 1.0.0-beta.1 | retry і DLQ на черзі kit, meter |
| 1.0.0-beta.2 | сайдбар, роути керування, дашборд і алерти |
| 1.0.0-rc.1 | load-тест, місяць у dev на копії продових флоу |
| 1.0.0 | перший продакшн-реліз |

Розмір L (3-4 тижні). Ухвалено: лідера немає, уся координація через `coord` kit; DLQ пише флоу, а не палітра; `delay` лише в пам'яті і з лімітами, довші затримки через jobs; ліміти не перевизначаються з msg (SOX); rate limit і msg rate перенесені зі scheduler. Старого аналога в проді немає, тож перехід ручний, за чеклістом README. Виняток із правила kit про npm лише від 1.0.0: одноразова 0.1.0 bootstrap-версія під dist-tag `bootstrap`, не `latest`; production-реліз залишається 1.0.0.

## 11. Рішення реалізації і відступи (KIT-NR-17)

Реалізація 1.0.0-rc.4 спирається на `@redkern/node-red-kit` 1.3.0. Пункти нижче фіксують, де код свідомо відходить від тексту ТЗ або від правила Node-RED, і чому.

| № | Де | Рішення | Причина |
|---|---|---|---|
| D1 | FLC-CFG-2, ноди | Ім'я лімітера живе в полі `limiter`, а не `name`; порожнє означає ID ноди | `name` у Node-RED це підпис ноди на полотні; змішування ламає FLC-UI-1 |
| D2 | FLC-DUP-2 | `duplicate` з `reason: done` не має `firstSeenAt` | `claim` kit 1.3.0 зберігає лише токен, а формат ключа coord це контракт (KIT-CRD-10); поле потребує зміни kit |
| D3 | FLC-LIM-5 | `consume: false` дозволено лише з алгоритмом `window` | `gcra` kit завжди списує; read-only перевірки GCRA в kit немає |
| D4 | FLC-CFG-4 | Дефолт для `release` це fail-open, для `commit` fail-closed | ТЗ не задає їх; lease звільниться за TTL, а провал commit треба бачити |
| D5 | FLC-CFG-4, FLC-RTY | Retry з fail-open без Redis шле msg на `dlq` з `reason: redis_down` | Пропуск на вихід `retry` без затримки дав би гарячий цикл |
| D6 | FLC-RTY-4 | Збій без `msg.error.code` і без статусу вважається retryable | Помилки function-нод і багатьох палітр не мають коду |
| D7 | FLC-MTR-1..2 | Под накопичує локальні секундні buckets; один атомарний скрипт раз на секунду записує їх і claim-ить/рахує звітне вікно, відкладене на 2 слоти; час береться з Redis `TIME`, TTL стану — 2 вікна + 5 с | Один запит на секунду на meter і grace slots дають змогу зібрати відкладені batches інших подів без окремого Redis-запиту на звіт |
| D8 | FLC-CFG-5 | Поза `coord` лишилися: `SET NX` і CAS release режиму `simple`, скрипт лічильника meter (через `defineScripts`), `HINCRBY` статистики для сайдбара раз на 5 с, `DEL` і читання в адмін-роутах | У kit 1.3.0 немає примітивів для цього; рішення по msg і далі один `EVALSHA` або один `SET` |
| D9 | FLC-CTL-1 | Аудиторський рядок пише дію, ключ і час, а користувач показаний як `admin(redkern.flowctl.write)` | Фасад роутів kit 1.3.0 не передає `req.user` |
| D10 | FLC-RTY-7 | Trace переживає спроби, бо `msg.redkern.trace` серіалізується разом з msg | Модуля `trace` у kit 1.3.0 ще немає |
| D11 | FLC-NFR-3 | Subpath `testing` дає `createFakeBackend` і `install(RED)` поверх фейку coord kit | `createFlowHarness` (KIT-TEST-2) у kit 1.3.0 ще немає |
| D12 | FLC-LIM-3 | Утримані в режимі `delay` msg при закритті йдуть на `limited` через `node.send` | Після abort kit закриває переданий `send`; інакше msg зникли б |
| D13 | Розділ 2 | Категорія `redkern flow-control`, як у ТЗ, хоча `names()` kit дає `redkern flowctl` | ТЗ і макет редактора |
| D14 | FLC-UI-4 | Статуси скорочені до 20 символів: `new 139/s dup 0.4%`, `98% ok cap 1.1k/h`, `2/3 leases wait 1` | kit обрізає текст до 19 символів |
| D15 | FLC-MET-1 | Окремий листенер на 9556 піднімається лише з `REDKERN_FLOWCTL_METRICS_TOKEN`; без нього метрики йдуть через джерело kit у prometheus-палітру | Як у gateway: один листенер kit або loopback, або токен (KIT-HTTP-6) |
| D16 | FLC-UI-3 | Сайдбар і роути працюють лише з `adminAuth` у settings.js, без нього роути відповідають 503 | KIT-AUTH-4 |
| D17 | FLC-LIM-1, критерій 1 | Рішення ухвалене 2026-11-23 і внесене в ТЗ: дефолт `burst` автоматичний (`1 + ceil(50 мс / крок)`, 1 для кроку від 1 с) замість фіксованого 1 | Фіксований `burst: 1` втрачає слот, на який msg не прийшло точно вчасно. Load-тест: 10/с 10 хв, 3→6 подів: `burst: 1` 5935 з 6001 (-1.1%), `burst: 2` 6001 з 6002 (0.02%); 500/с 15 с: `burst: 1` -32%, `burst: 2` -1.7%, авто (26) 0.04%. Жорстку стелю дає `window` |
| D18 | FLC-UI-5 | Замість link-порту з віртуальним дротом нода має значок-посилання через `RED.view.annotations` (Node-RED >= 4.1); клік переходить або відкриває меню | Полотно Node-RED малює link-порти й віртуальні дроти лише для `link in`, `link out` і `link call`; значок не змінює флоу, тож FLC-UI-4 (кнопок на нодах немає) не порушує |
| D19 | FLC-MET-2 | Метрика `redkern_flowctl_semaphore_capacity{node}` доповнює `semaphore_in_use` для алерту на 100% заповнення | Кількість слотів не можна визначити за часом очікування |

Відкриті питання до kit: `firstSeenAt` у claim (D2), read-only GCRA (D3), `req.user` у фасаді роутів (D9), `trace` (D10), `createFlowHarness` (D11).
