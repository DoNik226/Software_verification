FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /workspace
COPY pom.xml .
COPY dr-orchestrator-api/pom.xml dr-orchestrator-api/
COPY dr-orchestrator-incident-service/pom.xml dr-orchestrator-incident-service/
COPY dr-orchestrator-script-processor/pom.xml dr-orchestrator-script-processor/
COPY dr-orchestrator-diagnostic-data-service/pom.xml dr-orchestrator-diagnostic-data-service/
COPY dr-orchestrator-agent/pom.xml dr-orchestrator-agent/
COPY dr-orchestrator-script-processor/src dr-orchestrator-script-processor/src
RUN apk add --no-cache maven && mvn -B clean package -DskipTests -pl dr-orchestrator-script-processor

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /workspace/dr-orchestrator-script-processor/target/*.jar app.jar
EXPOSE 8082
ENTRYPOINT ["java", "-jar", "app.jar"]
