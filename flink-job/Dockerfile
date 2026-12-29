FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -q -DskipTests dependency:go-offline
COPY src ./src
RUN mvn -q -DskipTests package dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/dependency

FROM flink:1.20-java17
COPY --from=build /build/target/flink-feature-job-0.1.0.jar /opt/flink/usrlib/feature-job.jar
COPY --from=build /build/target/flink-feature-job-0.1.0.jar /opt/flink/lib/feature-job.jar
COPY --from=build /build/target/dependency/ /opt/flink/lib/
