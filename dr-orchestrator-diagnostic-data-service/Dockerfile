FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /workspace
COPY pom.xml .
COPY dr-orchestrator-api/pom.xml dr-orchestrator-api/
COPY dr-orchestrator-incident-service/pom.xml dr-orchestrator-incident-service/
COPY dr-orchestrator-script-processor/pom.xml dr-orchestrator-script-processor/
COPY dr-orchestrator-diagnostic-data-service/pom.xml dr-orchestrator-diagnostic-data-service/
COPY dr-orchestrator-agent/pom.xml dr-orchestrator-agent/
COPY dr-orchestrator-diagnostic-data-service/src dr-orchestrator-diagnostic-data-service/src
RUN apk add --no-cache maven && mvn -B clean package -DskipTests -pl dr-orchestrator-diagnostic-data-service

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /workspace/dr-orchestrator-diagnostic-data-service/target/*.jar app.jar
EXPOSE 8083
ENTRYPOINT ["java", "-jar", "app.jar"]
