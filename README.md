# Практикум по ETL на Spark и Airflow

Соберите дневной отчёт по платежам и возвратам. Spark считает чистые поступления по городам, Airflow проверяет входные данные и публикует результат. Затем платёжный шлюз доставит старый возврат. Ваша задача — пересчитать нужный день и показать, что повторный запуск сохранил правильные суммы.

## Скачайте и запустите стенд

Понадобятся Git, Docker с Compose v2 и терминал bash или zsh (Linux, macOS или WSL2). Ориентир для Docker — 4 CPU и 6 ГБ памяти. Первая сборка скачает образы Spark 3.5.6, Airflow 2.10.5 и Java 17.

```bash
git clone https://github.com/alkovpro/hse-etl-lab.git
cd hse-etl-lab
docker compose up -d --build
```

Все дальнейшие команды выполняйте из этой папки. Заготовки уже на своих местах: откройте [jobs/metrics.py](jobs/metrics.py) и [dags/daily_receipts.py](dags/daily_receipts.py) в редакторе. Compose подключает эти каталоги к Airflow, поэтому правки на ноутбуке сразу доступны в контейнере.

```bash
docker compose ps
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Войдите в Airflow как `admin` с паролем из последней команды. Если файл пароля ещё не появился, дождитесь первого запуска Airflow и повторите команду. Найдите DAG `daily_receipts` и оставьте расписание на паузе. В Spark Master проверьте, что зарегистрировался один воркер. [Airflow](http://localhost:8080) · [Spark Master](http://localhost:8082)

## Соберите отчёт

1. Загрузите базовую поставку командой `docker compose exec airflow python /lab/jobs/control.py deliver base`. В каталоге [fixtures/base](fixtures/base) есть CSV за 1 и 2 июня. Рассчитайте итог по каждому городу вручную.
2. Реализуйте `aggregate(events)` в `jobs/metrics.py`. Оставьте одну операцию на `event_id`. Платёж прибавляет сумму в копейках, возврат её вычитает. Верните по одной строке на город со столбцами `city`, `operations` и `net_kop`.
3. Дополните `dags/daily_receipts.py`. После `check_input` задача `spark_stage` должна выполнить `spark-submit /lab/jobs/etl.py "$DAY"`. После неё `publish_checked` выполняет `python /lab/jobs/control.py publish "$DAY"`. Используйте `BashOperator`, `env=day` и `append_env=True`, как в первой задаче. Для `spark_stage` задайте `execution_timeout=timedelta(minutes=5)`.
4. Проверьте граф, выполните бэкфилл и запишите хеши за оба дня.

```bash
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow tasks list daily_receipts --tree
docker compose exec airflow airflow dags backfill daily_receipts -s 2026-06-01 -e 2026-06-02
docker compose exec airflow cat /lab/data/mart/2026-06-01.json
docker compose exec airflow sha256sum /lab/data/mart/2026-06-{01,02}.json
```

## Пересчитайте день с поздним возвратом

Загрузите возврат и прочитайте опубликованный отчёт за 1 июня. Предскажите, когда читатель увидит новую сумму. Запустите бэкфилл за этот день и сравните оба хеша с предыдущими. Ещё раз выполните ту же команду бэкфилла и проверьте хеши после повтора.

```bash
docker compose exec airflow python /lab/jobs/control.py deliver late
docker compose exec airflow cat /lab/data/mart/2026-06-01.json
docker compose exec airflow airflow dags backfill daily_receipts -s 2026-06-01 -e 2026-06-01 --reset-dagruns -y
docker compose exec airflow sha256sum /lab/data/mart/2026-06-{01,02}.json
```

## Выясните, кто повторяет работу при сбое

**Остановка воркера.** В первом терминале выполните однодневный бэкфилл с демонстрационной задачей.

```bash
docker compose exec -e SPARK_WORKER_DEMO=1 airflow airflow dags backfill daily_receipts \
  -s 2026-06-01 -e 2026-06-01 --reset-dagruns -y
```

Пока приложение работает, откройте вкладку Executors в [интерфейсе драйвера Spark](http://localhost:4040). Дождитесь активной задачи. Во втором терминале из того же каталога проверьте, что появилась строка с `task_attempt=0` для текущего приложения. Остановите воркер и посмотрите, какие узлы DAG ещё работают.

```bash
docker compose exec spark-worker sh -c 'grep -H worker_demo_host /tmp/spark-work/app-*/*/stderr'
docker compose stop spark-worker
```

Верните воркер командой `docker compose start spark-worker`. Дождитесь завершения бэкфилла и повторите чтение журналов исполнителей. Сравните ID приложения, номера исполнителей и номера попыток.

**Ошибка драйвера.** При работающем воркере создайте одноразовую метку и запустите пересчёт. Найдите в Airflow Grid логи двух последних попыток `spark_stage` за 1 июня. Сопоставьте их с регистрациями в Spark Master. По каким строкам видно, кто назначил повтор?

```bash
docker compose exec airflow touch /tmp/fail-spark-stage-once-2026-06-01
docker compose exec -e AIRFLOW_RETRY_DEMO=1 airflow airflow dags backfill daily_receipts \
  -s 2026-06-01 -e 2026-06-01 --reset-dagruns -y
docker compose logs spark-master | grep 'Registered app net-receipts-2026-06-01-airflow-try-'
```

После занятия выполните `docker compose down`. Результаты расчётов и история запусков сохранятся в именованных томах.

## Сверка с готовым решением

Эталонные [функция расчёта](solution/metrics.py) и [DAG](solution/daily_receipts.py) лежат в `solution/`. Чтобы запустить стенд с ними, выполните из корня:

```bash
docker compose -f compose.yaml -f compose.solution.yaml up -d --build
```

Эта конфигурация подключает в контейнер два файла решения. Командой `docker compose up -d` вы вернётесь к своему коду. Оба режима по умолчанию используют одни и те же тома с данными и историей запусков.
