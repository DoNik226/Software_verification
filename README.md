# DR-оркестратор (Система автоматизированного аварийного восстановления)

Многомодульный проект на **Java 21 + Spring Boot**:
1. `dr-orchestrator-api` (порт `8080`)
2. `dr-orchestrator-incident-service` (порт `8081`)
3. `dr-orchestrator-script-processor` (порт `8082`)
4. `dr-orchestrator-diagnostic-data-service` (порт `8083`)
5. `dr-orchestrator-agent` (порт `8084`)

## Топики Apache Kafka
- `dr.incidents` — входящие инциденты от API и внешних систем
- `dr.incidents.dlq` — очередь битых/невалидных сообщений (DLQ)
- `dr.script-runs` — задачи запуска сценариев восстановления
- `dr.agent-commands` — команды агентам
- `dr.agent-responses` — ответы/отчеты от агентов

## Запуск в Docker
```bash
docker compose up -d --build
```

## Запуск тестов
- Модульные тесты (Б1–Б25):
```bash
mvn test
```
- Интеграционные тесты (И1–И4, требуется запущенный Docker):
```bash
mvn verify
```
