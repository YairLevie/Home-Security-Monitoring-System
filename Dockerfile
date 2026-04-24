FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY code/ .
RUN mvn clean package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /
COPY --from=build /app/target/*.jar app.jar
EXPOSE 8080 9080 8280/udp
ENTRYPOINT ["java", "-jar", "/app.jar"]
