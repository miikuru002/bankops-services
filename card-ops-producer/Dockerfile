# syntax=docker/dockerfile:1

# ---------- Build ----------
FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /app

# Copiamos los poms primero (cache de capa)
COPY pom.xml ./
COPY card-ops-producer/pom.xml ./card-ops-producer/pom.xml
COPY dispatch-consumer/pom.xml ./dispatch-consumer/pom.xml

# Instala el padre en el repo local del contenedor (cacheado con BuildKit)
RUN --mount=type=cache,target=/root/.m2 \
    mvn --batch-mode -e -N install

# Descarga dependencias solo del módulo que nos interesa (cacheado con BuildKit)
RUN --mount=type=cache,target=/root/.m2 \
    mvn --batch-mode -e -DskipTests -pl card-ops-producer -am dependency:go-offline

# Copiamos el código fuente real
COPY card-ops-producer/src ./card-ops-producer/src

# Compila solo card-ops-producer (y sus dependencias necesarias, -am)
RUN --mount=type=cache,target=/root/.m2 \
    mvn --batch-mode -e -DskipTests -pl card-ops-producer -am package

# ---------- Runtime ----------
FROM eclipse-temurin:17-jre
WORKDIR /opt/app
COPY --from=build /app/card-ops-producer/target/card-ops-producer-*.jar app.jar

ENV JAVA_OPTS=""
EXPOSE 8085
ENTRYPOINT ["sh","-c","java $JAVA_OPTS -jar app.jar"]