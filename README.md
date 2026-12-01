# Финальный проект Kafka — «Покупай выгодно»

В этом проекте магазин отправляет товары в Kafka. Запрещённые товары отфильтровываются, а разрешённые попадают в каталог. Клиент может искать товары и получать рекомендации.

## Что используется

- Два Kafka-кластера по 3 брокера (KRaft).
- TLS, клиентские сертификаты и ACL.
- Kafka Streams для проверки товаров.
- MirrorMaker 2 для копирования данных во второй кластер.
- Kafka Connect для записи разрешённых товаров в файл.
- PostgreSQL для поиска товаров и хранения рекомендаций.
- HDFS и Spark для аналитики.
- JMX Exporter, Prometheus, Grafana и Alertmanager.
- Python, Java и Docker Compose.

## Как запустить

Нужны Docker с Compose v2, Git и Bash. На Windows можно использовать WSL2 с Docker Desktop. Для всего стенда рекомендуется выделить Docker 16 ГБ RAM, 6 CPU и 25 ГБ диска.

```bash
git clone https://github.com/SVFr13nD/final_practicum.git
cd final_practicum
bash scripts/start.sh
bash scripts/demo.sh
bash scripts/verify.sh
```

Первый скрипт создаёт сертификаты, запускает сервисы, создаёт топики и настраивает ACL. Второй отправляет тестовые данные и запускает Spark. Третий проверяет работу системы, включая остановку одного тестового брокера и доставку алерта.

Проверки рассчитаны на чистый локальный стенд. Ожидаемый результат последнего скрипта — `ALL INTEGRATION CHECKS PASSED`. Реальный статус автоматических проверок можно посмотреть во вкладке [Actions](https://github.com/SVFr13nD/final_practicum/actions).

Остановить:

```bash
bash scripts/stop.sh
```

## Как всё работает

```text
SHOP API -> Kafka primary -> Kafka Streams -> разрешённые товары
                                            |
                                            +-> PostgreSQL
                                            +-> Kafka Connect (файл)
                                            +-> MirrorMaker 2
CLIENT API -> PostgreSQL -> Kafka primary -> MirrorMaker 2
                                            |
                                            v
                                    Kafka secondary -> HDFS -> Spark
                                            ^                  |
                                            +-- рекомендации -+
```

Первый кластер принимает товары и действия клиентов. Фильтр проверяет ID товара по списку запретов. Если товар запрещён, он не попадёт в каталог. При позднем запрете товар удаляется из каталога, а после снятия запрета возвращается.

Во второй кластер копируются разрешённые товары и события клиентов. Из него данные записываются в HDFS. Spark считает интерес пользователя к категориям (просмотр — 1, корзина — 3, покупка — 5, отзыв — 2) и выбирает три товара. Результат записывается в топик `recommendations` и попадает в PostgreSQL.

## Топики

| Кластер | Топик | Назначение |
|---|---|---|
| primary | products.raw | Товары от магазинов |
| primary | products.banned | Список запретов |
| primary | products.filtered | Разрешённые товары |
| primary | products.invalid | Некорректные данные |
| primary | client.events | Запросы и действия клиентов |
| secondary | primary.products.filtered | Копия каталога |
| secondary | primary.client.events | Копия событий |
| secondary | recommendations | Рекомендации |

У основных топиков 3 партиции, RF=3 и min.insync.replicas=2. Запись с acks=all может работать при отказе одного брокера. Все Kafka-клиенты подключаются по TLS с собственным сертификатом. ACL ограничивают запись и чтение по ролям: например, магазин может писать только в products.raw.

## Команды

Загрузить товары из файла data/products.jsonl:

```bash
docker compose run --rm shop
```

Поиск и рекомендации:

```bash
docker compose run --rm client services.cli search 'часы' --user alice
docker compose run --rm client services.cli recommend --user alice
```

Действие клиента:

```bash
docker compose run --rm client services.cli event cart p001 --user alice
```

Запретить товар, посмотреть запреты и снять запрет:

```bash
docker compose run --rm moderator services.cli ban add p001
docker compose run --rm moderator services.cli bans
docker compose run --rm moderator services.cli ban remove p001
```

Пересчитать рекомендации после поступления данных в HDFS:

```bash
docker compose run --rm analytics
```

Обработка асинхронная, поэтому для ручных проверок надо дождаться поступления данных. В demo.sh уже есть проверки с ожиданием.

## Мониторинг

| Сервис | Адрес |
|---|---|
| Grafana | http://localhost:3000/d/marketplace-kafka |
| Prometheus | http://localhost:9090 |
| Alertmanager | http://localhost:9093 |
| HDFS | http://localhost:9870 |
| Kafka Connect | http://localhost:8083/connectors |
| Список запретов | http://localhost:8090/bans |

Grafana: admin / marketplace-demo (только учебный стенд).

JMX Exporter собирает метрики с шести брокеров. Prometheus забирает их, Grafana показывает доступность, нагрузку и состояние реплик. При недоступности метрик брокера Alertmanager отправляет уведомление в локальный webhook. Реальные уведомления сохраняются в evidence/alerts.jsonl.

## Проверка

Примеры команд и ожидаемых результатов находятся в [examples/walkthrough.md](examples/walkthrough.md). Соответствие требованиям задания — в [examples/acceptance.md](examples/acceptance.md). После выполнения проверки реальные логи находятся в evidence/ и в артефактах GitHub Actions.

Подробности реализации: [docs/implementation.md](docs/implementation.md).

Это учебный стенд на одном Docker-хосте. Он не защищён от отказа самого хоста. Файл Kafka Connect — журнал для отладки, актуальный каталог находится в PostgreSQL. Секреты генерируются локально и не хранятся в Git.
