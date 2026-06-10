FROM gradle:8.13-jdk21-alpine AS builder
WORKDIR /app
COPY . .
RUN gradle jar --no-daemon -x test

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=builder /app/build/libs/actors-seat-distribution-api-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]