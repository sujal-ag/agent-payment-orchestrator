FROM maven:3-eclipse-temurin-21-alpine AS build
WORKDIR /src
COPY . .
RUN mvn -q -B -DskipTests package

FROM eclipse-temurin:21-jre-alpine
ARG MODULE
COPY --from=build /src/${MODULE}/target/${MODULE}.jar /app.jar
USER 1000
ENTRYPOINT ["java", "-jar", "/app.jar"]
