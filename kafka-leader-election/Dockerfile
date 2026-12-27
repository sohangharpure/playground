FROM gradle:9.2.1-jdk25 AS build
WORKDIR /workspace
COPY build.gradle settings.gradle ./
COPY leader-election-library ./leader-election-library
COPY trades-adapter ./trades-adapter
COPY price-adapter ./price-adapter
ARG MODULE
RUN gradle :${MODULE}:bootJar --no-daemon

FROM eclipse-temurin:25-jre
WORKDIR /app
ARG MODULE
COPY --from=build /workspace/${MODULE}/build/libs/*-SNAPSHOT.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
