FROM maven:3.9.16-eclipse-temurin-21 AS build
WORKDIR /src
COPY java/pom.xml ./
RUN mvn -q dependency:go-offline
COPY java/Benchmark.java ./
RUN mvn -q compile dependency:copy-dependencies -DoutputDirectory=target/lib
FROM eclipse-temurin:21-jre-jammy
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target /app
COPY scripts/monitor.py /monitor.py
ENTRYPOINT ["python3", "/monitor.py", "java", "-cp", "/app/classes:/app/lib/*", "Benchmark"]
