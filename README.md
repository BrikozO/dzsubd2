# Домашняя работа 3 — Cassandra

Сервис аудита сохраняет действия пользователей (`login`, `purchase`, `view`)
и возвращает последние события пользователя. Решение находится в
[solution.py](solution.py), проверки — в предоставленном [lab.py](lab.py).
Для сдачи подготовлены результаты запусков, объяснения и десять скриншотов;
видео не требуется.

Прогон **8 ноября 2026 года, 21:55–22:02 МСК (18:55–19:02 UTC)**:
все пять сценариев завершились со статусом
`passed`, всего **40 проверок**. Результаты относятся к одной итоговой версии
`solution.py`; идентификатор версии и таблица статусов — в
[сводке результатов](results/README.md).

## 1. Стенд и воспроизведение

Используются три узла `cassandra:5.0.4`, keyspace `hw3`, `SimpleStrategy`
с replication factor `3` и встроенный Python-драйвер `3.29.0`.
Узлы работают во внутренней Docker-сети, порты на хост не опубликованы.
Фактическое имя дата-центра при `SimpleSnitch` — `datacenter1`.
Достаточно Docker с Compose; Cassandra и Python-драйвер на хост устанавливать
не требуется. Первый запуск скачивает образ и ждёт готовности узлов.

Все команды выполняются из корня проекта в Bash или Zsh. Основные сценарии
пересоздают **учебный keyspace `hw3`**. Запускать их нужно последовательно.
В сохранённом прогоне сценарии запускались по одному:
`data → bulk → consistency → статистика → compaction → трассировка → compact → repair → metrics`.
Файл `logs/all.txt` объединяет вывод четырёх основных сценариев.
Отдельная команда `all` тоже доступна, но использует порядок
`data → compaction → bulk → consistency`. Повторный запуск перезаписывает
соответствующие результаты. После изменения `solution.py` проверки нужно
выполнить снова.

### Основные сценарии и сравнение сжатия

```bash
set -euo pipefail
mkdir -p results/logs
docker compose up -d 2>&1 | tee results/logs/startup.txt
docker compose run --rm -T --entrypoint python3 lab \
  -c 'import cassandra; print("cassandra-driver", cassandra.__version__)' \
  2>&1 | tee results/logs/driver.txt
docker compose exec -T c1 nodetool status hw3 \
  | tee results/logs/cluster-status.txt
docker compose run --rm -T lab fixtures 2>&1 | tee results/logs/fixtures.txt
```

Перед продолжением в `nodetool status hw3` должны быть **три строки `UN`**.
После пересоздания контейнеров Docker может назначить новые IP, и Cassandra
требуется время для согласования состава кластера. Статус `healthy` проверяет
отдельный узел и сам по себе не подтверждает готовность всех трёх реплик.
Если строк меньше трёх, повторить команду `nodetool status hw3` через 10 секунд.

```bash
docker compose run --rm -T -e PYTHONUNBUFFERED=1 lab data \
  2>&1 | tee results/logs/all.txt
docker compose run --rm -T -e PYTHONUNBUFFERED=1 lab bulk \
  2>&1 | tee -a results/logs/all.txt
docker compose run --rm -T -e PYTHONUNBUFFERED=1 lab consistency \
  2>&1 | tee -a results/logs/all.txt
docker compose exec -T c1 nodetool flush hw3
docker compose exec -T c1 nodetool tablestats hw3.user_actions \
  | tee results/tablestats.txt
docker compose exec -T c1 nodetool tablestats hw3.user_actions_none \
  | tee results/tablestats_plain.txt
```

После `consistency` таблицы содержат по 2000 событий: пользователи `2001` и `2002`,
по 1000 строк каждый. Повторы измерений перезаписывают те же первичные ключи.
Именно это состояние используется для сравнения сжатия. Команда `flush`
сбрасывает memtable на диск. Те же действия выполняет `bash ops.sh tablestats`.

### TTL, трассировка, компакция и repair

Сценарий `compaction` выполняется после сохранения статистики сжатия.
Сразу после него сохраняем трассировку истёкших событий, затем готовим
отдельные живые данные для принудительной компакции. Если использовалась
команда `all`, здесь `compaction` нужно повторить: его данные уже заменены
следующими сценариями внутри `all`.

```bash
docker compose run --rm -T -e PYTHONUNBUFFERED=1 lab compaction \
  2>&1 | tee results/logs/compaction.txt | tee -a results/logs/all.txt
docker compose exec -T c1 cqlsh --no-color -e \
  'CONSISTENCY QUORUM; TRACING ON; SELECT * FROM hw3.user_actions WHERE user_id = 3001; TRACING OFF;' \
  2>&1 | tee results/ttl_trace.txt
docker compose exec -T c1 cqlsh --no-color -e \
  "SELECT table_name, compaction, default_time_to_live, gc_grace_seconds FROM system_schema.tables WHERE keyspace_name = 'hw3' AND table_name = 'user_actions';" \
  2>&1 | tee results/logs/twcs-schema.txt

for demo_user in 4001 4002; do
  docker compose run --rm -T --no-deps --entrypoint python3 lab - "$demo_user" <<'PY'
import sys
from cassandra.query import ConsistencyLevel
import lab
import solution

cluster = lab.connect()
try:
    session = lab.connect_hw3(cluster)
    user = int(sys.argv[1])
    count = solution.insert_events(session, 'user_actions', user, 100,
                                   ConsistencyLevel.ALL)
    print('Демонстрация компакции: user_id=%d, строк=%d, уровень=ALL' %
          (user, count))
finally:
    cluster.shutdown()
PY
  docker compose exec -T c1 nodetool flush hw3 user_actions
done 2>&1 | tee results/logs/compaction-seed.txt

docker compose exec -T c1 nodetool tablestats hw3.user_actions \
  | tee results/logs/compaction-before.txt
date -u '+%Y-%m-%dT%H:%M:%SZ' | tee results/logs/compact-started-at.txt
bash ops.sh compact
docker compose exec -T c1 nodetool tablestats hw3.user_actions \
  | tee results/logs/compaction-after.txt
docker compose exec -T c1 nodetool repair hw3 \
  2>&1 | tee results/repair.txt
docker compose run --rm -T -e PYTHONUNBUFFERED=1 lab metrics \
  2>&1 | tee results/logs/metrics.txt
```

Две партии по 100 событий и отдельные `flush` создают SSTable, которые можно
объединить. Уровень `ALL` гарантирует, что к моменту `flush` запись подтверждена
в том числе узлом `c1`. Эти данные нужны только для демонстрации и не относятся
к измерениям `bulk`, `consistency` или сжатия.

После сбора результатов стенд останавливается с сохранением томов:

```bash
docker compose down
```

## 2. Таблицы и модель данных

Обе таблицы имеют следующую структуру:

| Поле | Тип | Назначение |
|---|---|---|
| `user_id` | `int` | Partition key: пользователь |
| `event_time` | `timestamp` | Clustering key, порядок `DESC` |
| `event_type` | `text` | Тип действия |
| `payload` | `text` | Детали события в JSON |

Первичный ключ — `(user_id, event_time)`. Партиционирование по пользователю
соответствует основному запросу: его лента читается из одной партиции.
`event_time DESC` позволяет взять последние события через `LIMIT`, без
сортировки в Python и без `ALLOW FILTERING`. Для очень активных пользователей
в производственной системе потребовалось бы дополнительно ограничивать размер
партиции, например разделением по дням.

В `user_actions` включён `LZ4Compressor`; у `user_actions_none` сжатие отключено
через `{'enabled': 'false'}`. В остальном структура одинакова.

Два события одного пользователя с одинаковым `event_time` имеют один первичный
ключ. Обычный `INSERT` выполняет upsert: отдельная строка для второго события
не создаётся, а значения ячеек разрешаются по timestamp записи. Для аудита это
означает потерю различимости событий. Вариант расширения — добавить
`event_id uuid` и ключ `(user_id, event_time, event_id)` с порядком
`event_time DESC, event_id ASC`. Требуемая в задании схема сохранена;
расширение здесь только предложено. См. [модель ключей Cassandra](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/ddl.html).

`data` проверяет схему, сжатие, 20 контрольных строк и чтение пяти последних:
индексы `19, 18, 17, 16, 15`; у первого события тип `purchase`, а в JSON —
`seq = 19`. Время событий отсчитывается от `2026-01-01 00:00:00 UTC` с шагом
одна минута; в Python оно представлено без `tzinfo`, как и результат драйвера.

## 3. Подготовленные запросы, вставка и чтение

`insert_events` готовит один `INSERT` на вызов, затем привязывает значения
через `bind` для каждой записи. `read_last` использует подготовленный запрос
с параметрами пользователя и лимита. Имя таблицы задаётся доверенным сценарием:
идентификатор таблицы нельзя передать как значение плейсхолдера.

PreparedStatement позволяет серверу повторно использовать разобранный запрос,
а драйверу — передавать параметры отдельно от CQL и сериализовать их с учётом
типов. Это уменьшает повторный разбор и передачу текста запроса. В шаблоне
измеряется весь вызов функции, включая `prepare`, генерацию данных и сетевые
обращения; это не чистое время работы сервера. См. [документацию драйвера](https://docs.datastax.com/en/developer/python-driver/latest/getting_started/index.html).

| Нагрузка `bulk` | Количество | Суммарное время | Среднее на запись |
|---|---:|---:|---:|
| Пользователь `1001`, три типа событий, `ONE`, таблица с LZ4 | 10 000 | 27,271 с | 2,7271 мс |

Среднее: `27,271 × 1000 / 10 000 = 2,7271 мс`. Во второй таблице также
проверены 10 000 строк, но время её заполнения не входит в этот замер.
Источник: [results.json](results/results.json),
`scenarios.bulk.artifacts.bulk`, и [общий вывод сценариев](results/logs/all.txt).

## 4. Консистентность

Уровень задаётся через `bound.consistency_level`, отдельно на каждом запросе.
Одна и та же сессия используется для разных уровней, поэтому изменение её
глобальных настроек не требуется.

| Уровень | Запись 1000 событий, мс | Чтение 20 событий, мс |
|---|---:|---:|
| `ONE` | 2883 | 9 |
| `QUORUM` | 5358 | 10 |

Значения — медианы пяти прогонов после одного прогрева. Источник:
`scenarios.consistency.artifacts.consistency` в [results.json](results/results.json);
исходные значения и `seconds_samples` хранятся в секундах. Это время всей серии
из 1000 записей и одного чтения 20 строк, а не задержка одной записи.
Харнесс округляет секунды до трёх знаков, поэтому разрешение сохранённых
значений — 1 мс; нулевое округлённое значение не означает нулевую задержку.
В этом прогоне серия записей на `QUORUM` заняла примерно в 1,86 раза больше
времени, чем на `ONE`; медианы чтения составили 9 и 10 мс соответственно
для `ONE` и `QUORUM`.

При `N = 3` уровень `ONE` требует одного ответа, `QUORUM` — двух.
Запись направляется всем трём репликам при обоих уровнях: меняется число
подтверждений, которых ждёт координатор. Условие `W + R > N` обеспечивает
пересечение множеств подтверждённой записи и чтения. Для `QUORUM/QUORUM`
это `2 + 2 > 3`; для `ONE/ONE` и смешанных `ONE/QUORUM` пересечение
не гарантировано. При обычных упорядоченных timestamp и отсутствии
конкурирующих записей чтение кворумом видит последнюю успешную запись
кворумом. Это не транзакционная изоляция и не общая гарантия линейризуемости.
См. [Tunable Consistency](https://cassandra.apache.org/doc/stable/cassandra/architecture/dynamo).

Для журнала аудита выбран бы `QUORUM` на записи и чтении: важна видимость
подтверждённого события, при этом допустима недоступность одного узла.
`ONE` уместен для ленты, допускающей временно устаревшие данные и отдающей
приоритет доступности. Три контейнера на одном хосте используют общие ресурсы;
короткие замеры чувствительны к кешам, JIT, GC и нагрузке. Они не доказывают,
что один уровень всегда быстрее другого.

## 5. Сжатие SSTable

Статистика снята на `c1` после `consistency`, до TTL-демонстрации и repair.
В обеих таблицах одинаковые 2000 логических строк. `flush` нужен потому,
что сжатие и размеры SSTable относятся к файлам на диске, а не к memtable.

| Таблица | Space used (total), байт | SSTable count | SSTable Compression Ratio |
|---|---:|---:|---:|
| `user_actions` — LZ4 | 35 503 | 1 | 0,40277 |
| `user_actions_none` — без сжатия | 79 520 | 1 | −1,00000 (не применяется) |

Источники: [tablestats.txt](results/tablestats.txt) и
[tablestats_plain.txt](results/tablestats_plain.txt).
В этом измерении таблица с LZ4 занимает на 44 017 байт, или примерно на 55,35%,
меньше места: `1 − 35503 / 79520`. Это размер на одном узле, не сумма по кластеру.
`Space used (total)` учитывает компоненты SSTable, поэтому соотношение
общих размеров не обязано совпадать с коэффициентом сжатия блока данных.
У таблицы без сжатия `−1` обозначает отсутствие применимого коэффициента.

LZ4 требует CPU при создании SSTable во время flush и компакции; чтение
сжатых блоков требует распаковки. Взамен уменьшаются объём файлов и дисковый
ввод-вывод. Повторяющиеся типы событий и похожие JSON в этом журнале хорошо
подходят для сжатия. Изменение настройки не переписывает уже существующие
SSTable автоматически. См. [Compression](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compression.html).

## 6. Bloom-фильтр

| Метрика `hw3.user_actions` | Значение |
|---|---:|
| Bloom filter false positives | 0 |
| Bloom filter false ratio | 0,00000 |

Источник: [tablestats.txt](results/tablestats.txt).
Bloom-фильтр проверяет наличие **ключа партиции в конкретной SSTable**.
Отрицательный ответ означает, что ключа там точно нет, поэтому поиск в этом
файле можно пропустить. Положительный ответ означает «возможно есть» и требует
дальнейшей проверки. Ложноположительный ответ приводит к лишнему поиску;
ложноотрицательных ответов у корректного фильтра нет.

Метрики показывают число и долю наблюдавшихся ложных положительных ответов.
Это наблюдение за выполненными чтениями, а не заданный параметр
`bloom_filter_fp_chance`. Нули допустимы: нагрузка небольшая, целевых чтений
отсутствующих ключей не было, а статистика собрана сразу после flush.
Нулевое наблюдение не означает, что ложные срабатывания невозможны.

Фильтр особенно полезен при точечных чтениях среди многих SSTable, где
нужная партиция есть лишь в части файлов. При полном сканировании, редких
чтениях или чтении из памяти польза меньше. Повышение точности требует
дополнительной памяти. См. [Bloom Filters](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/bloom_filters.html).

## 7. Repair

Команда `bash ops.sh repair` запускает `nodetool repair hw3` на `c1`.
Полный вывод сохраняется в [repair.txt](results/repair.txt).
В прогоне от 8 ноября команда завершилась сообщением
`Repair completed successfully`; в параметрах зафиксировано `incremental: true`.
В данном стенде RF равен числу узлов, поэтому каждый узел хранит реплики
всех диапазонов. В общем случае repair одного узла не означает repair
всего кластера.

Anti-entropy repair сравнивает данные общих диапазонов реплик с помощью
Merkle-деревьев и передаёт различия вне пути пользовательского чтения.
Он нужен, например, после недоступности реплики и пропущенных обновлений.
По умолчанию `nodetool repair` выполняет incremental repair; для полного
варианта существует `--full`.

Read repair исправляет расхождения в рамках данных, затронутых чтением;
он не охватывает все непрочитанные данные. Hinted handoff доставляет сохранённые
подсказки о пропущенных изменениях после короткой недоступности узла, но его
возможности ограничены и он не заменяет регулярную сверку реплик.

Без repair расхождения могут сохраняться, а слабое чтение — возвращать старые
значения. Если маркер удаления уже очищен, реплика, пропустившая удаление,
может вернуть старые данные в кластер. Поэтому все нужные диапазоны следует
сверять в пределах `gc_grace_seconds`, с запасом на длительность repair.
См. [Repair](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/repair.html).

## 8. TTL и компакция

| Параметр или проверка | Результат |
|---|---|
| Стратегия | `TimeWindowCompactionStrategy` |
| Окно | `DAYS`, размер `1` |
| `default_time_to_live` | `2592000` секунд — 30 дней |
| `gc_grace_seconds` | `864000` секунд — 10 дней, значение не изменялось |
| Пять событий с TTL 5 секунд | До истечения: 5; после ожидания 8 секунд: 0 |

Источники: `scenarios.compaction.artifacts.compaction` в
[results.json](results/results.json), [вывод проверки](results/logs/compaction.txt),
[схема TWCS](results/logs/twcs-schema.txt) и [трассировка](results/ttl_trace.txt).
История фактически выполненной компакции: [compaction.txt](results/compaction.txt).
Свежая запись `hw3.user_actions` от `2026-11-08T19:01:40.456 UTC` имеет тип
`Major compaction`, `bytes_in = 3559`, `bytes_out = 3369`.
Количество SSTable уменьшилось с **2 до 1**, общий размер — с **14 009 до
8636 байт**; см. [до](results/logs/compaction-before.txt) и
[после](results/logs/compaction-after.txt). Байты в истории относятся к данным
операции компакции, а общий размер включает другие компоненты SSTable.
Трассировка показывает `Read 0 live rows and 10 tombstone cells` на прочитанных
репликах. Здесь считаются ячейки: пять событий содержали по два обычных поля
(`event_type`, `payload`), поэтому число tombstone cells не равно числу строк.

TWCS группирует SSTable по временным окнам, что удобно для преимущественно
неизменяемого журнала с одинаковым сроком хранения: целиком истёкшие файлы
проще освобождать. STCS группирует файлы по размеру и может смешивать данные
разного возраста, задерживая освобождение места. STCS технически работает
и с TTL; TWCS лучше соответствует этому характеру данных. В активном окне
сама TWCS использует принцип STCS. См. [TWCS](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/twcs.html).

Окна TWCS определяются timestamp записей в SSTable, а не произвольным полем
`event_time`. TTL отсчитывается от записи значения. Поэтому фиксированная дата
событий в январе 2026 года не приводит к их немедленному истечению при запуске
в ноябре. `USING TTL 5` переопределяет срок для тестовых вставок.

После истечения TTL строка перестаёт возвращаться при чтении, но её данные
не обязаны немедленно исчезнуть с диска. Для очистки нужны подходящая
компакция, истечение grace period и условия безопасного удаления. В работе
`gc_grace_seconds` не уменьшался: принудительная компакция демонстрирует
объединение SSTable, а не мгновенную физическую очистку всех tombstones.
См. [Compaction overview](https://cassandra.apache.org/doc/stable/cassandra/managing/operating/compaction/overview.html).

TTL позволяет задавать срок хранения при записи и обходиться без отдельного
процесса массовых `DELETE`, поиска устаревших строк и дополнительного потока
запросов удаления. При этом TTL также создаёт истёкшие значения/tombstones:
стоимость очистки и необходимость согласования реплик остаются.

## 9. Результаты и скриншоты

Сводка статусов находится в [results.json](results/results.json).
Основные текстовые артефакты перечислены в [results/README.md](results/README.md).
Измерения сжатия относятся к состоянию после `consistency`; TTL, компакция
и repair — к отдельной последующей демонстрации. Это разные состояния
учебного keyspace, а не одновременные измерения одной таблицы.

Скриншоты сняты в терминале во время выполнения команд 8 ноября 2026 года.
Оригинальные изображения сохранены без редактирования; числовые результаты
совпадают с JSON и текстовыми логами этого прогона.

| № | Скриншот | Что подтверждает |
|---|---|---|
| 1 | [Кластер](results/screenshots/CleanShot%202026-11-08%20at%2021.55.20@2x.png) | Три узла `UN` |
| 2 | [Схема и чтение](results/screenshots/CleanShot%202026-11-08%20at%2021.56.17@2x.png) | Все 16 проверок `data` |
| 3 | [Вставка 10 000](results/screenshots/CleanShot%202026-11-08%20at%2021.58.07@2x.png) | Обе таблицы заполнены; 27,271 с |
| 4 | [ONE и QUORUM](results/screenshots/CleanShot%202026-11-08%20at%2021.59.36@2x.png) | Запись 2,883 / 5,358 с; чтение 0,009 / 0,010 с |
| 5 | [Сжатие и Bloom](results/screenshots/CleanShot%202026-11-08%20at%2021.59.55@2x.png) | Размеры 35 503 / 79 520 байт, Bloom 0 |
| 6 | [Проверка TTL](results/screenshots/CleanShot%202026-11-08%20at%2022.00.35@2x.png) | TWCS, TTL 30 дней, пять строк → ноль |
| 7 | [Трассировка](results/screenshots/CleanShot%202026-11-08%20at%2022.01.09@2x.png) | Ноль живых строк и 10 tombstone cells |
| 8 | [Компакция](results/screenshots/CleanShot%202026-11-08%20at%2022.01.49@2x.png) | Окно 1 DAYS, SSTable 2 → 1, свежая история |
| 9 | [Repair](results/screenshots/CleanShot%202026-11-08%20at%2022.02.24@2x.png) | `Repair completed successfully` |
| 10 | [Итоговые проверки](results/screenshots/CleanShot%202026-11-08%20at%2022.02.45@2x.png) | Все 10 проверок `metrics` |

Код четырёх функций доступен в `solution.py` для сопоставления со схемой,
запросами и результатами. На скриншоте истории компакций также видна запись
предыдущего прогона; к текущей демонстрации относится запись от `19:01:40.456 UTC`.
