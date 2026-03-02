# Kafka broker with Jolokia JMX agent for metric scraping
FROM confluentinc/cp-kafka:7.7.1

USER root

# Download Jolokia JVM agent
RUN mkdir -p /opt/jolokia && \
    curl -sL https://repo1.maven.org/maven2/org/jolokia/jolokia-jvm/1.7.2/jolokia-jvm-1.7.2.jar \
      -o /opt/jolokia/jolokia-jvm.jar

# Custom entrypoint: skips Jolokia during kafka-storage format, loads it
# only for the broker JVM to avoid BindException on the Jolokia port.
COPY entrypoint.sh /opt/entrypoint.sh
RUN chmod +x /opt/entrypoint.sh

USER appuser

CMD ["/opt/entrypoint.sh"]
