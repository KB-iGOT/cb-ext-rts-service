FROM eclipse-temurin:17-jre

RUN useradd -ms /bin/bash appuser
COPY target/cb-ext-rts-loadgen.jar /opt/
RUN chown -R appuser:appuser /opt
USER appuser
WORKDIR /opt

EXPOSE 7017
ENV JAVA_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+UseG1GC"
CMD ["/bin/bash", "-c", "java $JAVA_OPTIONS -jar /opt/cb-ext-rts-loadgen.jar"]
