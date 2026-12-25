FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml ./
RUN mvn -q dependency:copy-dependencies -DoutputDirectory=lib
COPY Benchmark.java ./
RUN javac -cp 'lib/*' -d classes Benchmark.java

FROM eclipse-temurin:21-jre
COPY --from=build /app /app
ENTRYPOINT ["java", "-cp", "/app/classes:/app/lib/*", "Benchmark"]
