FROM maven:3.9-eclipse-temurin-21 AS builder
WORKDIR /app

# Cache dependencies separately from source (faster rebuilds)
COPY pom.xml .
RUN mvn dependency:go-offline -B -q

COPY src src
RUN mvn package -Dmaven.test.skip=true -B -q

# ─── Runtime stage ────────────────────────────────────────────────────────────
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

RUN addgroup -S fleet && adduser -S fleet -G fleet
USER fleet

COPY --from=builder /app/target/fleet-tracker-*.jar app.jar

EXPOSE 8080

# Virtual threads + container-aware heap sizing
ENTRYPOINT ["java", \
  "-XX:+UseContainerSupport", \
  "-XX:MaxRAMPercentage=75.0", \
  "-Djava.security.egd=file:/dev/./urandom", \
  "-jar", "app.jar"]
