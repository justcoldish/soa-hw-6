# Smart Warehouse: Kafka + Cassandra

## Запуск

```
docker compose up -d --build
```

Поднимаются Kafka, Schema Registry, три ноды Cassandra, миграции, WMS (продюсер), consumer, Prometheus и Grafana. Ноды Cassandra стартуют по очереди, весь подъем занимает 2-3 минуты

- Swagger WMS: http://localhost:8010/docs
- Consumer: http://localhost:8020/health и http://localhost:8020/metrics
- Grafana: http://localhost:3000, дашборд открывается без логина, для правки admin / admin
- Prometheus и алерты: http://localhost:9090/alerts
- Schema Registry: http://localhost:8081

Порты меняются через WMS_PORT, CONSUMER_PORT, GRAFANA_PORT, PROMETHEUS_PORT, SCHEMA_REGISTRY_PORT

```
GRAFANA_PORT=3001 docker compose up -d --build
```

Стоп

```
docker compose down -v
```

## Тесты

Сценарии 1-5 и 8: цикл склада, дубль, событие вне порядка, DLQ и две версии схемы. Тест берет уникальные товары и зоны, поэтому его можно гонять много раз

```
docker compose run --rm --build test
```

## Решения

- Все события лежат в одном топике warehouse-events с тремя партициями. Ключ product_id, у заказов order_id: события одного товара обрабатываются по порядку
- Consumer group warehouse-state-consumer, автокоммит выключен. Offset коммитится после записи в Cassandra или DLQ, поэтому после рестарта обработка продолжается с последнего обработанного события
- Каждое событие читает текущие остатки с QUORUM, считает новые значения и пишет все таблицы одним logged batch. В тот же batch идет отметка в processed_events, поэтому таблицы не расходятся, а событие не применяется дважды
- Счетчики Cassandra не подошли: их нельзя класть в batch с обычными таблицами и повтор счетчика не идемпотентен
- Дубли отсекаются по event_id в processed_events. TTL отметки 30 дней, это больше хранения топика в Kafka
- Порядок: у каждого остатка в зоне хранится время последнего примененного события. Событие старше него игнорируется целиком. При одинаковом времени событие применяется
- WMS проверяет только типы полей, бизнес-правила проверяет consumer. Нулевое или отрицательное количество, пустой заказ, повторный или неизвестный заказ, уход остатка в минус отправляются в warehouse-events-dlq с исходным событием, кодом и причиной ошибки, временем и offset
- Недоступность Cassandra не отправляет событие в DLQ: consumer повторяет его раз в секунду и считает ошибки в cassandra_write_errors_total
- Keyspace с NetworkTopologyStrategy и RF 3. Запись QUORUM. Чтение тоже QUORUM: consumer читает перед записью, и только R + W > RF гарантирует, что он видит последнюю запись. ONE быстрее, но после падения ноды может вернуть старый остаток и испортить расчет. Без одной ноды QUORUM работает, без двух нет
- /health отвечает 503, если основной цикл больше 15 секунд не достает до Kafka или Cassandra не отвечает на QUORUM
- Lag считается в основном цикле: последний offset партиции минус закоммиченный. Если остановить контейнер, /metrics пропадет вместе с ним, поэтому для демо роста lag у consumer есть пауза и продолжение. На падение контейнера отдельный алерт ConsumerDown
- Миграции Cassandra лежат в cassandra/migrations и применяются по порядку отдельным контейнером при каждом старте. Все миграции идемпотентны

## Модель данных

| Таблица | Partition key | Clustering key | Запрос |
|---|---|---|---|
| inventory_by_product_zone | product_id, zone_id | | остаток товара в зоне, его читает consumer перед каждой записью |
| inventory_by_product | product_id | zone_id | остатки товара по всем зонам, итог по товару в static колонках |
| inventory_by_zone | zone_id | product_id | все товары в зоне |
| orders | order_id | line | заказ с позициями, статус в static колонке |
| events_by_product | product_id | event_at DESC, event_id | история событий товара, новые сверху |
| processed_events | event_id | | проверка дубля |

- В inventory_by_product_zone составной partition key: каждая строка в своей маленькой партиции, точечное чтение и запись не трогают остальные зоны
- В inventory_by_product итог по всем зонам хранится в static колонках партиции товара, один запрос возвращает и зоны, и итог
- Зона в inventory_by_zone и товар в inventory_by_product это clustering key, поэтому все строки одной зоны или товара лежат в одной партиции и читаются одним запросом

## Эволюция схемы

Схема события в Avro, одна запись на все типы событий. Subject warehouse-events-value, совместимость BACKWARD: новая схема читает данные старой. V2 добавила supplier_id со значением по умолчанию null. WMS при старте регистрирует обе версии, реестр отклоняет несовместимую. V1 или V2 выбирается параметром schema_version, по умолчанию 2

Consumer читает событие в схеме, с которой оно записано. Если поля supplier_id нет, это V1 и колонка supplier_id в истории остается null, у V2 значение пишется

Как добавить новую версию:

1. Скопировать wms/event_v2.avsc в event_v3.avsc и добавить поле со значением по умолчанию
2. Проверить совместимость в реестре, команда ниже
3. Добавить версию 3 в регистрацию WMS
4. Если поле надо хранить, добавить миграцию V3 в cassandra/migrations с ALTER TABLE ADD IF NOT EXISTS
5. Добавить в consumer ветку для новой версии, старые версии продолжают читаться

```
docker run --rm -i python:3.13-slim python -c "import json, sys; print(json.dumps({'schema': sys.stdin.read()}))" < wms/event_v2.avsc | curl -s localhost:8081/compatibility/subjects/warehouse-events-value/versions/latest --json @-
curl localhost:8081/subjects/warehouse-events-value/versions
curl localhost:8081/subjects/warehouse-events-value/versions/1
curl localhost:8081/subjects/warehouse-events-value/versions/2
curl localhost:8081/config/warehouse-events-value
```

## Демо

```
API=localhost:8010
cql() { docker exec cassandra-1 cqlsh -e "$1"; }
```

Сценарий 1, цикл склада. После каждого события смотреть остатки

```
curl $API/events --json '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
curl $API/events --json '{"event_type":"PRODUCT_RESERVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}'
curl $API/events --json '{"event_type":"PRODUCT_MOVED","product_id":"SKU-001","zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}'
curl $API/events --json '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}'
curl $API/events --json '{"event_type":"ORDER_CREATED","order_id":"ORDER-1","items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":15}]}'
curl $API/events --json '{"event_type":"ORDER_COMPLETED","order_id":"ORDER-1"}'
```

```
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A'"
cql "SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-001'"
cql "SELECT * FROM warehouse.inventory_by_zone WHERE zone_id = 'ZONE-A'"
cql "SELECT * FROM warehouse.orders WHERE order_id = 'ORDER-1'"
cql "SELECT * FROM warehouse.events_by_product WHERE product_id = 'SKU-001'"
```

Сценарий 2, дубль: available остается 50

```
curl $API/events --json '{"event_id":"dup-1","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
curl $API/events --json '{"event_id":"dup-1","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-002' AND zone_id = 'ZONE-A'"
```

Сценарий 3, три таблицы согласованы

```
curl $API/events --json '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-003","zone_id":"ZONE-A","quantity":100}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-003' AND zone_id = 'ZONE-A'"
cql "SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-003'"
cql "SELECT * FROM warehouse.inventory_by_zone WHERE zone_id = 'ZONE-A' AND product_id = 'SKU-003'"
```

Сценарий 4, событие вне порядка: available остается 80

```
curl $API/events --json '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":100,"timestamp":"2026-01-01T12:00:00Z"}'
curl $API/events --json '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":20,"timestamp":"2026-01-01T12:05:00Z"}'
curl $API/events --json '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":50,"timestamp":"2026-01-01T12:02:00Z"}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-004' AND zone_id = 'ZONE-A'"
```

Сценарий 5, DLQ: невалидное событие уходит в DLQ, следующее обрабатывается

```
curl $API/events --json '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":-5}'
curl $API/events --json '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":7}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-005' AND zone_id = 'ZONE-A'"
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic warehouse-events-dlq --from-beginning --timeout-ms 5000
```

Сценарий 6, кластер без одной ноды: событие обрабатывается, available 150

```
docker exec cassandra-1 nodetool status
curl $API/events --json '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":200}'
docker stop cassandra-2
curl $API/events --json '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":50}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-006' AND zone_id = 'ZONE-A'"
```

ONE и QUORUM читают без одной ноды, ALL падает с Unavailable

```
cql "CONSISTENCY ONE; SELECT available FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-006' AND zone_id = 'ZONE-A'"
cql "CONSISTENCY QUORUM; SELECT available FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-006' AND zone_id = 'ZONE-A'"
cql "CONSISTENCY ALL; SELECT available FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-006' AND zone_id = 'ZONE-A'"
```

Без двух нод QUORUM недоступен: /health отвечает 503, consumer повторяет событие и применяет его, когда ноды вернутся

```
docker stop cassandra-3
curl -i localhost:8020/health
curl $API/events --json '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":10}'
curl -s localhost:8020/metrics | grep cassandra_write_errors_total
docker start cassandra-2 cassandra-3
```

Через минуту снова три ноды UN

```
docker exec cassandra-1 nodetool status
```

Сценарий 7, мониторинг: пауза consumer, 20 событий, lag растет, через 15 секунд алерт ConsumerLagHigh в Prometheus. После продолжения lag падает до 0

```
curl -i localhost:8020/health
curl -X POST localhost:8020/pause
for i in $(seq 1 20); do curl -s $API/events --json "{\"event_type\":\"PRODUCT_RECEIVED\",\"product_id\":\"SKU-007-$i\",\"zone_id\":\"ZONE-A\",\"quantity\":1}"; done
curl -s localhost:8020/metrics | grep -E "^consumer_lag|^events_processed_total"
curl -s localhost:9090/api/v1/alerts
curl -X POST localhost:8020/resume
```

Сценарий 8, две версии схемы в одном топике: у V1 supplier_id null, у V2 SUP-001

```
curl "$API/events?schema_version=1" --json '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-008","zone_id":"ZONE-A","quantity":10}'
curl "$API/events?schema_version=2" --json '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-008","zone_id":"ZONE-A","quantity":5,"supplier_id":"SUP-001"}'
cql "SELECT event_at, event_type, quantity, supplier_id FROM warehouse.events_by_product WHERE product_id = 'SKU-008'"
```

## БД

```
cql "DESCRIBE KEYSPACE warehouse"
cql "SELECT * FROM warehouse.inventory_by_zone WHERE zone_id = 'ZONE-A'"
```

Зайти руками:

```
docker exec -it cassandra-1 cqlsh
```

## Логи

Каждое событие в логе consumer: event_id, тип, версия схемы, партиция, offset и результат (applied, duplicate, stale, dlq)

```
docker compose logs -f wms consumer
```
