# One image, many roles. The role is chosen at run time via SPRING_PROFILES_ACTIVE
# (scheduler | consumer), not by building a different image. See docs/architecture.md §11.

# --- build stage ---
FROM eclipse-temurin:21-jdk AS build
WORKDIR /app
# Cache dependencies first: copy only what the resolve step needs.
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN ./mvnw -B dependency:go-offline
COPY src/ src/
RUN ./mvnw -B clean package -DskipTests

# --- run stage ---
FROM eclipse-temurin:21-jre AS run
WORKDIR /app
COPY --from=build /app/target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
